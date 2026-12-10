"""MQTT transport: subscribe to the fleet, forward messages, publish commands.

Reconnection uses capped exponential back-off (1 s, 2 s, 4 s ... 30 s) so
that a broker restart does not turn 50 gateways into a thundering herd.
"""
from __future__ import annotations

import asyncio
import json
import logging
from typing import Any

import aiomqtt

from .config import Config
from .service import Gateway

log = logging.getLogger("sentinel.mqtt")


class MqttBridge:
    def __init__(self, cfg: Config, gw: Gateway):
        self.cfg = cfg
        self.gw = gw
        self._client: aiomqtt.Client | None = None
        self._outbox: asyncio.Queue[tuple[str, bytes]] = asyncio.Queue(1000)
        self.connected = False
        gw.send_command = self.send_command

    def send_command(self, dev: str, payload: dict[str, Any]) -> None:
        topic = f"{self.cfg.topic_prefix}/{dev}/cmd"
        try:
            self._outbox.put_nowait((topic, json.dumps(payload).encode()))
        except asyncio.QueueFull:
            log.error("command outbox full, dropping command for %s", dev)

    async def run(self) -> None:
        backoff = 1.0
        while True:
            try:
                async with aiomqtt.Client(self.cfg.mqtt_host, self.cfg.mqtt_port, identifier="sentinel-gateway",
                                          username=self.cfg.mqtt_username, password=self.cfg.mqtt_password,
                                          keepalive=30) as client:
                    self._client = client
                    self.connected = True
                    backoff = 1.0
                    log.info("connected to mqtt://%s:%d", self.cfg.mqtt_host, self.cfg.mqtt_port)
                    await client.subscribe(f"{self.cfg.topic_prefix}/+/+", qos=1)
                    sender = asyncio.create_task(self._drain(client))
                    try:
                        async for msg in client.messages:
                            payload = msg.payload if isinstance(msg.payload, (bytes, bytearray)) else b""
                            self.gw.handle(str(msg.topic), bytes(payload))
                    finally:
                        sender.cancel()
            except aiomqtt.MqttError as exc:
                self.connected = False
                log.warning("mqtt connection lost (%s); retrying in %.0f s", exc, backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 30.0)

    async def _drain(self, client: aiomqtt.Client) -> None:
        while True:
            topic, payload = await self._outbox.get()
            await client.publish(topic, payload, qos=1)
