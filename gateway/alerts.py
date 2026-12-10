"""Alert manager: turn fleet events into a short, de-duplicated alert list.

Rules (deliberately few, each one actionable by a maintenance team):

=================  ==========  ===============================================
rule               severity    raised when
=================  ==========  ===============================================
machine_warning    warning     a node enters WARNING
machine_alarm      critical    a node enters ALARM
node_offline       warning     LWT fired or heartbeat timed out
data_loss          info        a sequence gap of >= ``gap_threshold`` records
ota_failed         warning     a node reports ``ota_failed``
=================  ==========  ===============================================

An alert is identified by ``(device, rule)``. While it is open, repeated
triggers only bump its counter and timestamp, so a flapping sensor produces
one alert with ``count=37``, not 37 pages. An alert *resolves* automatically
when its condition clears (state back to NORMAL, node back online); it can
also be acknowledged by a human, which silences it without resolving it.
"""
from __future__ import annotations

import itertools
from collections.abc import Callable
from dataclasses import asdict, dataclass
from enum import StrEnum
from typing import Any


class Severity(StrEnum):
    INFO = "info"
    WARNING = "warning"
    CRITICAL = "critical"


@dataclass
class Alert:
    id: int
    dev: str
    rule: str
    severity: Severity
    message: str
    opened_ms: int
    updated_ms: int
    count: int = 1
    acknowledged: bool = False
    resolved_ms: int | None = None

    @property
    def open(self) -> bool:
        return self.resolved_ms is None


Sink = Callable[[str, Alert], None]  # (action, alert) with action in raised|updated|resolved


class AlertManager:
    def __init__(self, gap_threshold: int = 5, history: int = 500):
        self.gap_threshold = gap_threshold
        self.history = history
        self._ids = itertools.count(1)
        self._open: dict[tuple[str, str], Alert] = {}
        self._closed: list[Alert] = []
        self.sinks: list[Sink] = []

    def _emit(self, action: str, a: Alert) -> None:
        for sink in self.sinks:
            sink(action, a)

    def raise_(self, dev: str, rule: str, severity: Severity, message: str, now_ms: int) -> Alert:
        key = (dev, rule)
        a = self._open.get(key)
        if a is not None:
            a.count += 1
            a.updated_ms = now_ms
            a.message = message
            if severity == Severity.CRITICAL and a.severity != Severity.CRITICAL:
                a.severity = severity
                a.acknowledged = False  # escalation re-arms an acknowledged alert
            self._emit("updated", a)
            return a
        a = Alert(next(self._ids), dev, rule, severity, message, now_ms, now_ms)
        self._open[key] = a
        self._emit("raised", a)
        return a

    def resolve(self, dev: str, rule: str, now_ms: int) -> Alert | None:
        a = self._open.pop((dev, rule), None)
        if a is None:
            return None
        a.resolved_ms = now_ms
        self._closed.append(a)
        del self._closed[: -self.history]
        self._emit("resolved", a)
        return a

    def acknowledge(self, alert_id: int) -> bool:
        for a in self._open.values():
            if a.id == alert_id:
                a.acknowledged = True
                return True
        return False

    # ---- rule helpers ---------------------------------------------------
    def on_state(self, dev: str, state: str, now_ms: int) -> None:
        if state == "alarm":
            self.resolve(dev, "machine_warning", now_ms)
            self.raise_(dev, "machine_alarm", Severity.CRITICAL, f"{dev} entered ALARM", now_ms)
        elif state == "warning":
            self.resolve(dev, "machine_alarm", now_ms)
            self.raise_(dev, "machine_warning", Severity.WARNING, f"{dev} entered WARNING", now_ms)
        else:
            self.resolve(dev, "machine_alarm", now_ms)
            self.resolve(dev, "machine_warning", now_ms)

    def on_liveness(self, dev: str, alive: bool, why: str, now_ms: int) -> None:
        if alive:
            self.resolve(dev, "node_offline", now_ms)
        else:
            self.raise_(dev, "node_offline", Severity.WARNING, f"{dev} is {why}", now_ms)

    def on_gap(self, dev: str, missing: int, now_ms: int) -> None:
        if missing >= self.gap_threshold:
            self.raise_(dev, "data_loss", Severity.INFO, f"{dev}: {missing} records lost", now_ms)

    def open_alerts(self) -> list[dict[str, Any]]:
        order = {Severity.CRITICAL: 0, Severity.WARNING: 1, Severity.INFO: 2}
        alerts = sorted(self._open.values(), key=lambda a: (order[a.severity], -a.updated_ms))
        return [asdict(a) for a in alerts]

    def recent_closed(self, n: int = 50) -> list[dict[str, Any]]:
        return [asdict(a) for a in reversed(self._closed[-n:])]
