"""Fleet registry: who is out there, are they alive, and how healthy are they.

Liveness has two independent sources, because each alone is misleading:

* the **MQTT Last Will** (``status`` topic): the broker publishes ``offline``
  when a node's TCP session dies without a clean disconnect. Fast, but it
  needs the keep-alive to expire (90 s for a 60 s keep-alive), and it says
  nothing about a node that is connected but whose sampling task has hung;
* the **data heartbeat**: a NORMAL node publishes at least every 15 minutes
  (see the firmware's duty-cycle policy). No telemetry for
  ``heartbeat_timeout_s`` (default 20 min) means the node is *silent*, even if
  its TCP session is technically alive.

A device is reported ``online`` only if both sources agree.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass, field
from enum import StrEnum
from typing import Any

from .models import HealthState, Telemetry


class Liveness(StrEnum):
    ONLINE = "online"
    OFFLINE = "offline"   # LWT fired or status=offline
    SILENT = "silent"     # connected, but no data for too long
    UNKNOWN = "unknown"


@dataclass
class Device:
    dev: str
    first_seen_ms: int
    last_seen_ms: int = 0
    last_data_ms: int = 0
    connected: bool | None = None
    state: HealthState = HealthState.COMMISSIONING
    health_index: float | None = None
    score: float | None = None
    rms: float | None = None
    clock_synced: bool = False
    records: int = 0
    duplicates: int = 0
    missing: int = 0
    reboots: int = 0  # reconnections after an offline period (reboot or Wi-Fi loss)
    firmware: str | None = None
    ota: str | None = None  # last OTA event seen
    history: list[float] = field(default_factory=list)  # recent health index, for sparklines


class FleetRegistry:
    def __init__(self, heartbeat_timeout_s: int = 1200, sparkline_points: int = 60):
        self.heartbeat_timeout_ms = heartbeat_timeout_s * 1000
        self.sparkline_points = sparkline_points
        self.devices: dict[str, Device] = {}

    def _get(self, dev: str, now_ms: int) -> Device:
        d = self.devices.get(dev)
        if d is None:
            d = self.devices[dev] = Device(dev=dev, first_seen_ms=now_ms)
        return d

    def on_status(self, dev: str, online: bool, now_ms: int) -> Device:
        d = self._get(dev, now_ms)
        d.connected = online
        d.last_seen_ms = now_ms
        return d

    def on_telemetry(self, t: Telemetry, now_ms: int, synced: bool) -> tuple[Device, HealthState | None]:
        """Update the device; returns (device, previous_state if it changed)."""
        d = self._get(t.dev, now_ms)
        prev = d.state if d.records and d.state != t.state else None
        d.state = t.state
        d.health_index = t.health_index
        d.score = t.score
        d.rms = t.f.rms
        d.clock_synced = synced
        d.last_seen_ms = d.last_data_ms = now_ms
        d.connected = True if d.connected is None else d.connected
        d.records += 1
        if t.health_index is not None:
            d.history.append(round(t.health_index, 3))
            del d.history[: -self.sparkline_points]
        return d, prev

    def on_event(self, dev: str, event: str, now_ms: int) -> Device:
        d = self._get(dev, now_ms)
        d.last_seen_ms = now_ms
        if event.startswith("ota_"):
            d.ota = event
        return d

    def liveness(self, d: Device, now_ms: int) -> Liveness:
        if d.connected is False:
            return Liveness.OFFLINE
        if d.last_data_ms == 0:
            return Liveness.UNKNOWN
        if now_ms - d.last_data_ms > self.heartbeat_timeout_ms:
            return Liveness.SILENT
        return Liveness.ONLINE

    def snapshot(self, now_ms: int) -> list[dict[str, Any]]:
        out = []
        for d in sorted(self.devices.values(), key=lambda x: (-x.state.severity, x.dev)):
            row = asdict(d)
            row["state"] = d.state.value
            row["liveness"] = self.liveness(d, now_ms).value
            out.append(row)
        return out

    def summary(self, now_ms: int) -> dict[str, int]:
        s = {"devices": len(self.devices), "online": 0, "offline": 0, "silent": 0,
             "normal": 0, "warning": 0, "alarm": 0, "commissioning": 0}
        for d in self.devices.values():
            s[d.state.value] += 1
            lv = self.liveness(d, now_ms)
            if lv.value in s:
                s[lv.value] += 1
        return s
