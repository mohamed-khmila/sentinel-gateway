"""Edge time-series store on SQLite, with retention and roll-ups.

A gateway on a Raspberry Pi with an SD card must not grow without bound, and
it should not wear the card out either. The store therefore keeps

* raw records for ``raw_retention_h`` hours (default 48), for drill-down;
* hourly roll-ups (count, mean and max of the health index and RMS, worst
  state) for ``rollup_retention_d`` days (default 365), for trends.

Example of why roll-ups matter: 50 nodes in ALARM publish every 2 s, i.e.
2.2 million rows a day; a year of hourly roll-ups for the same fleet is
438 000 rows. WAL journaling keeps writes sequential and readers unblocked.
"""
from __future__ import annotations

import sqlite3
import threading
from dataclasses import dataclass
from typing import Any

from .models import FEATURES, Telemetry

SCHEMA = f"""
PRAGMA journal_mode=WAL;
PRAGMA synchronous=NORMAL;
CREATE TABLE IF NOT EXISTS telemetry (
    dev TEXT NOT NULL, seq INTEGER NOT NULL, ts INTEGER NOT NULL, synced INTEGER NOT NULL,
    state TEXT NOT NULL, score REAL, hidx REAL, thr REAL,
    {", ".join(f"{f} REAL" for f in FEATURES)},
    PRIMARY KEY (dev, ts, seq)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS telemetry_ts ON telemetry(ts);
CREATE TABLE IF NOT EXISTS rollup_hourly (
    dev TEXT NOT NULL, hour INTEGER NOT NULL, n INTEGER NOT NULL,
    hidx_mean REAL, hidx_max REAL, rms_mean REAL, rms_max REAL, worst INTEGER NOT NULL,
    PRIMARY KEY (dev, hour)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS gaps (
    dev TEXT NOT NULL, ts INTEGER NOT NULL, after_seq INTEGER NOT NULL, missing INTEGER NOT NULL
);
"""

HOUR_MS = 3_600_000


@dataclass
class StoreStats:
    raw_rows: int
    rollup_rows: int
    gap_events: int
    missing_records: int


class Store:
    def __init__(self, path: str = ":memory:", raw_retention_h: int = 48, rollup_retention_d: int = 365):
        self._db = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        self._db.row_factory = sqlite3.Row
        self._lock = threading.Lock()
        self.raw_retention_ms = raw_retention_h * HOUR_MS
        self.rollup_retention_ms = rollup_retention_d * 24 * HOUR_MS
        self._db.executescript(SCHEMA)

    def close(self) -> None:
        self._db.close()

    def insert(self, t: Telemetry, ts: int, synced: bool) -> None:
        cols = ["dev", "seq", "ts", "synced", "state", "score", "hidx", "thr", *FEATURES]
        vals: list[Any] = [t.dev, t.seq, ts, int(synced), t.state.value, t.score, t.health_index,
                           t.threshold, *(getattr(t.f, f) for f in FEATURES)]
        hour = ts - ts % HOUR_MS
        rms = t.f.rms
        with self._lock:
            self._db.execute("BEGIN")
            self._db.execute(
                f"INSERT OR IGNORE INTO telemetry ({', '.join(cols)}) VALUES ({', '.join('?' * len(cols))})", vals)
            # Incremental roll-up: running mean via n, so no re-scan is needed.
            self._db.execute(
                """INSERT INTO rollup_hourly VALUES (?, ?, 1, ?, ?, ?, ?, ?)
                   ON CONFLICT(dev, hour) DO UPDATE SET
                     hidx_mean = (hidx_mean * n + excluded.hidx_mean) / (n + 1),
                     hidx_max  = max(hidx_max, excluded.hidx_max),
                     rms_mean  = (rms_mean * n + excluded.rms_mean) / (n + 1),
                     rms_max   = max(rms_max, excluded.rms_max),
                     worst     = max(worst, excluded.worst),
                     n = n + 1""",
                (t.dev, hour, t.health_index or 0.0, t.health_index or 0.0, rms or 0.0, rms or 0.0,
                 t.state.severity))
            self._db.execute("COMMIT")

    def record_gap(self, dev: str, ts: int, after_seq: int, missing: int) -> None:
        with self._lock:
            self._db.execute("INSERT INTO gaps VALUES (?, ?, ?, ?)", (dev, ts, after_seq, missing))

    def history(self, dev: str, since_ms: int, limit: int = 2000) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._db.execute(
                "SELECT * FROM telemetry WHERE dev = ? AND ts >= ? ORDER BY ts DESC LIMIT ?",
                (dev, since_ms, limit)).fetchall()
        return [dict(r) for r in reversed(rows)]

    def hourly(self, dev: str, since_ms: int) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._db.execute(
                "SELECT * FROM rollup_hourly WHERE dev = ? AND hour >= ? ORDER BY hour", (dev, since_ms)).fetchall()
        return [dict(r) for r in rows]

    def enforce_retention(self, now_ms: int) -> tuple[int, int]:
        """Delete expired rows; returns (raw_deleted, rollups_deleted)."""
        with self._lock:
            raw = self._db.execute("DELETE FROM telemetry WHERE ts < ?", (now_ms - self.raw_retention_ms,)).rowcount
            roll = self._db.execute("DELETE FROM rollup_hourly WHERE hour < ?",
                                    (now_ms - self.rollup_retention_ms,)).rowcount
            self._db.execute("DELETE FROM gaps WHERE ts < ?", (now_ms - self.raw_retention_ms,))
        return raw, roll

    def stats(self) -> StoreStats:
        with self._lock:
            raw = self._db.execute("SELECT count(*) FROM telemetry").fetchone()[0]
            roll = self._db.execute("SELECT count(*) FROM rollup_hourly").fetchone()[0]
            g = self._db.execute("SELECT count(*), coalesce(sum(missing), 0) FROM gaps").fetchone()
        return StoreStats(raw, roll, g[0], g[1])

