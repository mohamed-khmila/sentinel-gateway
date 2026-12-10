"""Turning raw MQTT messages into clean, ordered, de-duplicated records.

Three real-world problems are handled here, each with a small, separately
testable class:

1. **Duplicates.** MQTT QoS 1 means *at least once*: after a reconnect the
   broker may redeliver a message the gateway already stored.
2. **Gaps.** The node's store-and-forward queue overwrites its oldest records
   during long outages, so some sequence numbers never arrive. The gateway
   must *say* so rather than draw a smooth line across missing data.
3. **Clocks.** Until a node has synchronised with NTP it stamps records with
   its uptime (a few thousand to a few million ms) instead of Unix time. The
   gateway detects this and substitutes its own receive time.
"""
from __future__ import annotations

import json
import time
from dataclasses import dataclass, field
from enum import StrEnum

from pydantic import ValidationError

from .models import NodeEvent, Telemetry

# Anything before 2023-11-14 cannot be a synchronised Unix timestamp in ms.
UNIX_MS_MIN = 1_700_000_000_000


class SeqVerdict(StrEnum):
    FIRST = "first"          # first record we ever saw from this node
    IN_ORDER = "in_order"
    GAP = "gap"              # some records were lost in between
    DUPLICATE = "duplicate"  # already processed (QoS 1 redelivery)
    RESET = "reset"          # node rebooted: its counter started again


@dataclass
class SeqResult:
    verdict: SeqVerdict
    missing: int = 0


@dataclass
class SequenceTracker:
    """Per-device sequence analysis.

    Example: after 10, 11, 12 the record 15 arrives: GAP, missing=2. If 13
    then arrives late, it is older than the newest record but has never been
    seen, so it is accepted (a sliding window of recently seen numbers tells
    late records from duplicates). If 12 arrives again, it is a DUPLICATE. A
    large backwards jump (more than ``reset_window``) means the node rebooted
    and its counter restarted from zero.
    """

    window: int = 256
    reset_window: int = 1024
    _last: dict[str, int] = field(default_factory=dict)
    _seen: dict[str, set[int]] = field(default_factory=dict)

    def observe(self, dev: str, seq: int) -> SeqResult:
        last = self._last.get(dev)
        seen = self._seen.setdefault(dev, set())
        if last is None:
            self._accept(dev, seq, seen)
            return SeqResult(SeqVerdict.FIRST)
        if seq in seen:
            return SeqResult(SeqVerdict.DUPLICATE)
        if seq == last + 1:
            self._accept(dev, seq, seen)
            return SeqResult(SeqVerdict.IN_ORDER)
        if seq > last + 1:
            self._accept(dev, seq, seen)
            return SeqResult(SeqVerdict.GAP, missing=seq - last - 1)
        if last - seq > self.reset_window:
            seen.clear()
            self._accept(dev, seq, seen)
            return SeqResult(SeqVerdict.RESET)
        # Late but unseen record (out-of-order delivery): store it, keep `last`.
        seen.add(seq)
        return SeqResult(SeqVerdict.IN_ORDER)

    def forget(self, dev: str) -> None:
        """Start afresh for a device, e.g. after it came back from offline.

        A node that rebooted restarts its counter at 0, which for a young node
        is indistinguishable from a duplicate of an old record. The reliable
        signal is the MQTT session: the firmware announces ``online`` once per
        connection. Records redelivered across that boundary are still
        de-duplicated by the store's primary key (device, timestamp, seq).
        """
        self._last.pop(dev, None)
        self._seen.pop(dev, None)

    def _accept(self, dev: str, seq: int, seen: set[int]) -> None:
        self._last[dev] = seq
        seen.add(seq)
        if len(seen) > self.window:
            floor = seq - self.window
            for s in [s for s in seen if s < floor]:
                seen.discard(s)


def normalize_timestamp(node_ts: int, received_ms: int | None = None) -> tuple[int, bool]:
    """Return (timestamp_ms, synced). Unsynced uptime stamps are replaced."""
    now = received_ms if received_ms is not None else int(time.time() * 1000)
    if node_ts >= UNIX_MS_MIN:
        return node_ts, True
    return now, False


@dataclass(frozen=True)
class Topic:
    prefix: str
    device: str
    kind: str  # status | telemetry | event | cmd

    @staticmethod
    def parse(topic: str, prefix: str) -> Topic | None:
        parts = topic.split("/")
        if len(parts) != 3 or parts[0] != prefix or not parts[1]:
            return None
        if parts[2] not in ("status", "telemetry", "event", "cmd"):
            return None
        return Topic(parts[0], parts[1], parts[2])


class PayloadError(ValueError):
    """Raised for payloads that are not valid JSON or fail validation."""


def parse_telemetry(payload: bytes) -> Telemetry:
    try:
        return Telemetry.model_validate(json.loads(payload))
    except (json.JSONDecodeError, UnicodeDecodeError, ValidationError) as exc:
        raise PayloadError(str(exc).splitlines()[0]) from exc


def parse_event(payload: bytes) -> NodeEvent:
    try:
        return NodeEvent.model_validate(json.loads(payload))
    except (json.JSONDecodeError, UnicodeDecodeError, ValidationError) as exc:
        raise PayloadError(str(exc).splitlines()[0]) from exc
