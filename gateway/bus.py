"""Tiny in-process fan-out bus feeding the dashboard's Server-Sent Events.

Each SSE client gets a bounded queue. A slow browser tab that stops reading
must not make the gateway buffer forever, so when a client's queue is full the
oldest event is dropped for that client only (the dashboard re-syncs from the
REST API on its next full refresh).
"""
from __future__ import annotations

import asyncio
import json
from typing import Any


class EventBus:
    def __init__(self, queue_size: int = 256):
        self.queue_size = queue_size
        self._subs: set[asyncio.Queue[str]] = set()

    def subscribe(self) -> asyncio.Queue[str]:
        q: asyncio.Queue[str] = asyncio.Queue(self.queue_size)
        self._subs.add(q)
        return q

    def unsubscribe(self, q: asyncio.Queue[str]) -> None:
        self._subs.discard(q)

    def publish(self, kind: str, data: Any) -> None:
        msg = f"event: {kind}\ndata: {json.dumps(data, separators=(',', ':'))}\n\n"
        for q in self._subs:
            if q.full():
                q.get_nowait()
            q.put_nowait(msg)

    @property
    def subscribers(self) -> int:
        return len(self._subs)
