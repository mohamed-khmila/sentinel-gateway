"""Staged OTA rollouts with automatic halt: the gateway as a fleet's safety net.

Pushing new firmware to every node at once is how a single bad build takes a
whole plant offline. The rollout controller instead updates the fleet in
*waves*, watches the outcome of each wave, and stops on its own if too many
nodes fail.

Example with 40 nodes and the default plan ``waves=[0.1, 0.5, 1.0]``:

* wave 1 (canary): 4 nodes receive ``{"ota": url}``. Each must report
  ``ota_confirmed`` (the node's post-update self-test passed, see the
  VibeSentinel firmware) within ``wave_timeout_s``.
* if at most ``max_failure_ratio`` of the wave failed, the controller waits
  ``soak_s`` (a bad build sometimes fails minutes later), then wave 2 brings
  the total to 20 nodes, and wave 3 to all 40.
* if 2 of the 4 canaries fail (50 % > 20 %), the rollout is **halted**: no
  further node is touched, and the failed nodes have already rolled back on
  their own thanks to the A/B bootloader.

Safety interlocks: a node in ALARM is never updated (the machine needs its
monitoring more than ever, and the reboot would blind it), and neither is a
node that is offline or silent. Such nodes are deferred to the next wave and
reported as ``skipped`` if still ineligible at the end.

The controller is a pure state machine driven by ``tick(now_ms)`` and
``on_event(...)``; time is always passed in, so tests run instantly with a
fake clock.
"""
from __future__ import annotations

import hashlib
import itertools
from collections.abc import Callable
from dataclasses import asdict, dataclass, field
from enum import StrEnum
from typing import Any


class RolloutState(StrEnum):
    RUNNING = "running"
    SOAKING = "soaking"
    COMPLETED = "completed"
    HALTED = "halted"
    ABORTED = "aborted"


class NodeOta(StrEnum):
    QUEUED = "queued"
    SENT = "sent"
    DOWNLOADING = "downloading"
    REBOOTING = "rebooting"
    CONFIRMED = "confirmed"
    FAILED = "failed"
    TIMEOUT = "timeout"
    SKIPPED = "skipped"


TERMINAL = {NodeOta.CONFIRMED, NodeOta.FAILED, NodeOta.TIMEOUT, NodeOta.SKIPPED}
FAILURES = {NodeOta.FAILED, NodeOta.TIMEOUT}


@dataclass
class RolloutPlan:
    url: str
    version: str
    waves: list[float] = field(default_factory=lambda: [0.1, 0.5, 1.0])
    max_failure_ratio: float = 0.2
    wave_timeout_s: int = 600
    soak_s: int = 120

    def validate(self) -> None:
        if not self.url.startswith("https://"):
            raise ValueError("firmware URL must be https:// (the node refuses anything else)")
        if not self.waves or any(not 0 < w <= 1 for w in self.waves) or self.waves != sorted(self.waves):
            raise ValueError("waves must be increasing fractions in (0, 1]")
        if self.waves[-1] != 1.0:
            raise ValueError("the last wave must cover the whole fleet (1.0)")
        if not 0 <= self.max_failure_ratio < 1:
            raise ValueError("max_failure_ratio must be in [0, 1)")


@dataclass
class NodeProgress:
    dev: str
    wave: int
    status: NodeOta = NodeOta.QUEUED
    sent_ms: int | None = None
    done_ms: int | None = None
    detail: str | None = None


Publisher = Callable[[str, dict[str, Any]], None]
Eligibility = Callable[[str], tuple[bool, str]]  # dev -> (eligible, reason)

_ids = itertools.count(1)


class Rollout:
    def __init__(self, plan: RolloutPlan, devices: list[str], publish: Publisher, eligible: Eligibility,
                 now_ms: int):
        plan.validate()
        if not devices:
            raise ValueError("no devices to update")
        self.id = next(_ids)
        self.plan = plan
        self.publish = publish
        self.eligible = eligible
        self.created_ms = now_ms
        self.state = RolloutState.RUNNING
        self.wave = 0
        self.reason: str | None = None
        self._soak_until = 0
        self._wave_started = now_ms
        # Deterministic but well-spread order: hashing with the rollout id
        # means the canaries differ between rollouts, so the same unlucky
        # node is not always the guinea pig.
        self.order = sorted(devices, key=lambda d: hashlib.sha256(f"{self.id}:{d}".encode()).hexdigest())
        self.nodes: dict[str, NodeProgress] = {}
        self._start_wave(now_ms)

    # ---- wave mechanics -------------------------------------------------
    def _target_count(self, wave: int) -> int:
        n = len(self.order)
        return max(1, round(self.plan.waves[wave] * n))

    def _start_wave(self, now_ms: int) -> None:
        self._wave_started = now_ms
        target = self._target_count(self.wave)
        last_wave = self.wave == len(self.plan.waves) - 1
        for dev in self.order:
            sent = sum(1 for p in self.nodes.values() if p.status != NodeOta.SKIPPED)
            if sent >= target:
                break
            prev = self.nodes.get(dev)
            if prev is not None and prev.status != NodeOta.SKIPPED:
                continue
            ok, why = self.eligible(dev)
            if not ok:
                if last_wave:
                    self.nodes[dev] = NodeProgress(dev, self.wave, NodeOta.SKIPPED, detail=why)
                continue
            self.nodes[dev] = NodeProgress(dev, self.wave, NodeOta.SENT, sent_ms=now_ms)
            self.publish(dev, {"ota": self.plan.url})
        if last_wave:
            for dev in self.order:
                if dev not in self.nodes:
                    _, why = self.eligible(dev)
                    self.nodes[dev] = NodeProgress(dev, self.wave, NodeOta.SKIPPED, detail=why)

    def _wave_nodes(self, wave: int) -> list[NodeProgress]:
        return [p for p in self.nodes.values() if p.wave == wave and p.status != NodeOta.SKIPPED]

    def on_event(self, dev: str, event: str, now_ms: int, detail: str | None = None) -> None:
        p = self.nodes.get(dev)
        if p is None or p.status in TERMINAL:
            return
        mapping = {"ota_start": NodeOta.DOWNLOADING, "ota_rebooting": NodeOta.REBOOTING,
                   "ota_confirmed": NodeOta.CONFIRMED, "ota_failed": NodeOta.FAILED}
        new = mapping.get(event)
        if new is None:
            return
        p.status = new
        p.detail = detail or p.detail
        if new in TERMINAL:
            p.done_ms = now_ms
        self.tick(now_ms)

    def tick(self, now_ms: int) -> None:
        if self.state not in (RolloutState.RUNNING, RolloutState.SOAKING):
            return
        if self.state == RolloutState.SOAKING:
            if now_ms >= self._soak_until:
                self.wave += 1
                self.state = RolloutState.RUNNING
                self._start_wave(now_ms)
            return

        wave_nodes = self._wave_nodes(self.wave)
        for p in wave_nodes:
            if p.status not in TERMINAL and p.sent_ms is not None and \
                    now_ms - p.sent_ms > self.plan.wave_timeout_s * 1000:
                p.status = NodeOta.TIMEOUT
                p.done_ms = now_ms
        done = [p for p in wave_nodes if p.status in TERMINAL]
        failed = [p for p in wave_nodes if p.status in FAILURES]

        # Halt as soon as the failure budget is exceeded: no need to wait for
        # the rest of a wave that is already a failure.
        if wave_nodes and len(failed) / len(wave_nodes) > self.plan.max_failure_ratio:
            self.state = RolloutState.HALTED
            self.reason = (f"wave {self.wave + 1}: {len(failed)}/{len(wave_nodes)} nodes failed "
                           f"(limit {self.plan.max_failure_ratio:.0%})")
            return
        if len(done) < len(wave_nodes):
            return
        if self.wave == len(self.plan.waves) - 1:
            self.state = RolloutState.COMPLETED
            return
        self.state = RolloutState.SOAKING
        self._soak_until = now_ms + self.plan.soak_s * 1000

    def abort(self, reason: str = "aborted by operator") -> None:
        if self.state in (RolloutState.RUNNING, RolloutState.SOAKING):
            self.state = RolloutState.ABORTED
            self.reason = reason

    # ---- reporting ------------------------------------------------------
    def counts(self) -> dict[str, int]:
        c = {s.value: 0 for s in NodeOta}
        for p in self.nodes.values():
            c[p.status.value] += 1
        c["not_started"] = len(self.order) - len(self.nodes)
        return c

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id, "state": self.state.value, "reason": self.reason,
            "wave": self.wave + 1, "waves": len(self.plan.waves), "plan": asdict(self.plan),
            "created_ms": self.created_ms, "fleet": len(self.order), "counts": self.counts(),
            "nodes": [asdict(p) | {"status": p.status.value} for p in self.nodes.values()],
        }
