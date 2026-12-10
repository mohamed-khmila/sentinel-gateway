"""The gateway core: routes every MQTT message through ingest, store, fleet,
alerts and rollouts. It has no network code of its own, so the whole
behaviour can be driven from tests by calling ``handle()`` with a fake clock.
"""
from __future__ import annotations

import logging
import time
from collections.abc import Callable
from typing import Any

from .alerts import Alert, AlertManager, Severity
from .bus import EventBus
from .config import Config
from .fleet import FleetRegistry, Liveness
from .ingest import PayloadError, SequenceTracker, SeqVerdict, Topic, normalize_timestamp, parse_event, parse_telemetry
from .models import HealthState
from .rollout import Rollout, RolloutPlan
from .store import Store

log = logging.getLogger("sentinel.gateway")

CommandPublisher = Callable[[str, dict[str, Any]], None]


def now_ms() -> int:
    return int(time.time() * 1000)


class Gateway:
    def __init__(self, cfg: Config, store: Store, bus: EventBus | None = None,
                 clock: Callable[[], int] = now_ms):
        self.cfg = cfg
        self.store = store
        self.bus = bus or EventBus()
        self.clock = clock
        self.seq = SequenceTracker()
        self.fleet = FleetRegistry(cfg.heartbeat_timeout_s)
        self.alerts = AlertManager(cfg.gap_alert_threshold)
        self.alerts.sinks.append(self._alert_sink)
        self.rollouts: dict[int, Rollout] = {}
        self.send_command: CommandPublisher = lambda dev, payload: None
        self._liveness: dict[str, Liveness] = {}
        self.rejected = 0

    # ---- MQTT entry point ----------------------------------------------
    def handle(self, topic: str, payload: bytes) -> None:
        t = Topic.parse(topic, self.cfg.topic_prefix)
        if t is None or t.kind == "cmd":
            return
        now = self.clock()
        try:
            if t.kind == "status":
                self._on_status(t.device, payload, now)
            elif t.kind == "telemetry":
                self._on_telemetry(t.device, payload, now)
            elif t.kind == "event":
                self._on_event(t.device, payload, now)
        except PayloadError as exc:
            self.rejected += 1
            log.warning("rejected %s from %s: %s", t.kind, t.device, exc)

    def _on_status(self, dev: str, payload: bytes, now: int) -> None:
        online = payload.strip() == b"online"
        was = self.fleet.devices.get(dev)
        if online:
            # The firmware publishes "online" exactly once per MQTT session, so
            # this marks a new session: after a reboot its sequence counter has
            # restarted. That is true even when the reboot was so quick that
            # the broker never published the Last Will.
            self.seq.forget(dev)
            if was is not None and was.connected is False:
                was.reboots += 1
        self.fleet.on_status(dev, online, now)
        self._check_liveness(dev, now)

    def _on_telemetry(self, dev: str, payload: bytes, now: int) -> None:
        rec = parse_telemetry(payload)
        if rec.dev != dev:
            raise PayloadError(f"device id mismatch: topic {dev}, payload {rec.dev}")
        verdict = self.seq.observe(dev, rec.seq)
        device = self.fleet.devices.get(dev)
        if verdict.verdict == SeqVerdict.DUPLICATE:
            if device:
                device.duplicates += 1
            return
        ts, synced = normalize_timestamp(rec.ts, now)
        self.store.insert(rec, ts, synced)
        device, prev = self.fleet.on_telemetry(rec, now, synced)
        if verdict.verdict == SeqVerdict.GAP:
            device.missing += verdict.missing
            self.store.record_gap(dev, ts, rec.seq - verdict.missing - 1, verdict.missing)
            self.alerts.on_gap(dev, verdict.missing, now)
        elif verdict.verdict == SeqVerdict.RESET:
            device.reboots += 1
        if prev is not None or verdict.verdict == SeqVerdict.FIRST:
            self.alerts.on_state(dev, rec.state.value, now)
        self._check_liveness(dev, now)
        self.bus.publish("telemetry", {"dev": dev, "ts": ts, "state": rec.state.value,
                                       "hidx": rec.health_index, "score": rec.score, "rms": rec.f.rms})

    def _on_event(self, dev: str, payload: bytes, now: int) -> None:
        ev = parse_event(payload)
        self.fleet.on_event(dev, ev.event, now)
        if ev.event == "state" and ev.state is not None:
            d = self.fleet.devices[dev]
            d.state = ev.state
            self.alerts.on_state(dev, ev.state.value, now)
        if ev.event == "ota_failed":
            self.alerts.raise_(dev, "ota_failed", Severity.WARNING, f"{dev}: OTA failed ({ev.err})", now)
        for r in self.rollouts.values():
            r.on_event(dev, ev.event, now, ev.err)
        self.bus.publish("event", {"dev": dev, "event": ev.event, "ts": now})

    # ---- periodic work ---------------------------------------------------
    def _check_liveness(self, dev: str, now: int) -> None:
        d = self.fleet.devices[dev]
        lv = self.fleet.liveness(d, now)
        if self._liveness.get(dev) == lv:
            return
        self._liveness[dev] = lv
        if lv in (Liveness.OFFLINE, Liveness.SILENT):
            self.alerts.on_liveness(dev, False, lv.value, now)
        elif lv == Liveness.ONLINE:
            self.alerts.on_liveness(dev, True, "online", now)

    def tick(self) -> None:
        """Call every few seconds: heartbeat timeouts, rollout timers."""
        now = self.clock()
        for dev in list(self.fleet.devices):
            self._check_liveness(dev, now)
        for r in self.rollouts.values():
            r.tick(now)

    def housekeeping(self) -> tuple[int, int]:
        """Call hourly: retention."""
        return self.store.enforce_retention(self.clock())

    # ---- rollouts ----------------------------------------------------------
    def eligible(self, dev: str) -> tuple[bool, str]:
        d = self.fleet.devices.get(dev)
        if d is None:
            return False, "unknown device"
        lv = self.fleet.liveness(d, self.clock())
        if lv != Liveness.ONLINE:
            return False, f"node is {lv.value}"
        if d.state == HealthState.ALARM:
            return False, "machine in ALARM: keep monitoring, update later"
        return True, ""

    def start_rollout(self, plan: RolloutPlan, devices: list[str] | None = None) -> Rollout:
        if any(r.state.value in ("running", "soaking") for r in self.rollouts.values()):
            raise ValueError("another rollout is in progress")
        targets = devices or sorted(self.fleet.devices)
        r = Rollout(plan, targets, self.send_command, self.eligible, self.clock())
        self.rollouts[r.id] = r
        return r

    # ---- views -------------------------------------------------------------
    def _alert_sink(self, action: str, a: Alert) -> None:
        log.info("alert %s: [%s] %s", action, a.severity.value, a.message)
        self.bus.publish("alert", {"action": action, "id": a.id, "dev": a.dev, "rule": a.rule,
                                   "severity": a.severity.value, "message": a.message})

    def overview(self) -> dict[str, Any]:
        now = self.clock()
        st = self.store.stats()
        return {"summary": self.fleet.summary(now), "alerts_open": len(self.alerts.open_alerts()),
                "store": st.__dict__, "rejected_payloads": self.rejected, "now_ms": now}
