#!/usr/bin/env python3
"""Simulate a fleet of VibeSentinel nodes over MQTT, for demos and integration tests.

Each virtual node behaves like the real firmware from the network's point of
view: it publishes ``online``/``offline`` (with a Last Will), telemetry with
sequence numbers and the same JSON schema, state-change events, and it reacts
to commands on its ``cmd`` topic (OTA, demo fault injection, recommission).

    python3 simulator/fleet_sim.py --nodes 12 --period 2 --degrade 2

Interesting knobs:
  --degrade N     N nodes develop a bearing fault over a few minutes
  --dropouts      nodes occasionally lose Wi-Fi, so some records never arrive
  --ota-fail P    probability that an OTA fails on a node (default 0.05);
                  a firmware URL containing "bad" fails with probability 0.7,
                  which is the easiest way to watch the gateway halt a rollout
"""
from __future__ import annotations

import argparse
import asyncio
import json
import random
import time

import aiomqtt


class Node:
    def __init__(self, idx: int, args: argparse.Namespace, rng: random.Random):
        self.dev = f"vs-{0xA10000 + idx * 7919:06x}"
        self.args = args
        self.rng = rng
        self.seq = 0
        self.state = "commissioning"
        self.windows = 0
        self.baseline_rms = rng.uniform(0.02, 0.05)
        self.degrade = idx < args.degrade
        self.severity = 0.0
        self.firmware = "1.0.0"
        self.rebooting = False
        self.pending: list[dict] = []

    # Roughly the shape of the real pipeline's output: a health index around
    # 0.5 when healthy (the level detector sits at rms / (2 x baseline)),
    # rising with fault severity, with noise and occasional spikes.
    def window(self) -> dict:
        self.windows += 1
        if self.degrade and self.windows > 40:
            self.severity = min(1.0, self.severity + 0.01)
        noise = self.rng.gauss(0, 0.05)
        spike = 2.5 if self.rng.random() < 0.01 else 0.0
        rms = self.baseline_rms * (1 + 1.5 * self.severity) * (1 + 0.05 * self.rng.gauss(0, 1))
        score = max(0.0, 0.05 + 14 * self.severity ** 1.5 + abs(noise) + spike)
        hidx = max(rms / (2 * self.baseline_rms), score / 1.2755)
        kurt = -0.9 + 6 * self.severity + 0.1 * self.rng.gauss(0, 1)
        b3 = min(0.95, 0.16 + 0.6 * self.severity)
        rest = (1 - b3)
        prev = self.state
        if self.windows <= 30:
            self.state = "commissioning"
        elif hidx > 3:
            self.state = "alarm"
        elif hidx > 1:
            self.state = "warning"
        elif hidx < 0.7:
            self.state = "normal"
        self.seq += 1
        rec = {
            "dev": self.dev, "seq": self.seq, "ts": int(time.time() * 1000), "state": self.state,
            "score": round(score, 4), "hidx": round(hidx, 4), "thr": 1.2755,
            "f": {"rms": round(rms, 4), "crest": round(3 + 4 * self.severity, 4), "kurtosis": round(kurt, 4),
                  "skewness": round(0.05 * self.rng.gauss(0, 1), 4), "band0": round(rest * 0.8, 4),
                  "band1": round(rest * 0.12, 4), "band2": round(rest * 0.08, 4), "band3": round(b3, 4)},
        }
        return {"rec": rec, "changed": prev != self.state}

    async def run(self, host: str, port: int) -> None:
        prefix = self.args.prefix
        will = aiomqtt.Will(f"{prefix}/{self.dev}/status", b"offline", qos=1, retain=True)
        while True:
            try:
                async with aiomqtt.Client(host, port, identifier=self.dev, will=will, keepalive=20) as c:
                    await c.publish(f"{prefix}/{self.dev}/status", b"online", qos=1, retain=True)
                    await c.subscribe(f"{prefix}/{self.dev}/cmd", qos=1)
                    while self.pending:  # e.g. ota_confirmed after the new image's self-test
                        await c.publish(f"{prefix}/{self.dev}/event", json.dumps(self.pending.pop(0)), qos=1)
                    listener = asyncio.create_task(self._listen(c))
                    try:
                        await self._loop(c)
                    finally:
                        listener.cancel()
            except aiomqtt.MqttError:
                pass
            if self.rebooting:
                # A real reboot drops the TCP session abruptly, so the broker
                # publishes our Last Will; the firmware restarts seq at 0.
                await self._publish_will()
                self.seq = 0
                await asyncio.sleep(self.args.period * self.rng.uniform(2, 4))
            else:
                await asyncio.sleep(1)
            self.rebooting = False

    async def _publish_will(self) -> None:
        # aiomqtt always disconnects cleanly, which suppresses the Will, so we
        # publish what the broker would have published on our behalf.
        try:
            async with aiomqtt.Client(self.args.host, self.args.port) as c:
                await c.publish(f"{self.args.prefix}/{self.dev}/status", b"offline", qos=1, retain=True)
        except aiomqtt.MqttError:
            pass

    async def _loop(self, c: aiomqtt.Client) -> None:
        prefix = self.args.prefix
        while not self.rebooting:
            await asyncio.sleep(self.args.period * self.rng.uniform(0.9, 1.1))
            w = self.window()
            if self.args.dropouts and self.rng.random() < 0.02:
                continue  # Wi-Fi hiccup longer than the node's buffer: record lost
            await c.publish(f"{prefix}/{self.dev}/telemetry", json.dumps(w["rec"]), qos=1)
            if w["changed"]:
                await c.publish(f"{prefix}/{self.dev}/event",
                                json.dumps({"event": "state", "state": self.state, "seq": self.seq}), qos=1)

    async def _listen(self, c: aiomqtt.Client) -> None:
        async for msg in c.messages:
            try:
                cmd = json.loads(bytes(msg.payload))  # type: ignore[arg-type]
            except (ValueError, TypeError):
                continue
            if "ota" in cmd:
                asyncio.create_task(self._ota(c, cmd["ota"]))
            if cmd.get("recommission"):
                self.windows, self.severity = 0, 0.0
            if "demo_fault" in cmd:
                self.degrade = True
                self.severity = float(cmd.get("severity", 0.5))

    async def _ota(self, c: aiomqtt.Client, url: str) -> None:
        prefix = self.args.prefix
        ev = f"{prefix}/{self.dev}/event"
        await c.publish(ev, json.dumps({"event": "ota_start", "url": url[:100]}), qos=1)
        await asyncio.sleep(self.rng.uniform(2, 6))  # download
        p_fail = 0.7 if "bad" in url else self.args.ota_fail
        if self.rng.random() < p_fail / 2:
            await c.publish(ev, json.dumps({"event": "ota_failed", "err": "ESP_ERR_OTA_VALIDATE_FAILED"}), qos=1)
            return
        await c.publish(ev, json.dumps({"event": "ota_rebooting"}), qos=1)
        await asyncio.sleep(0.5)
        if self.rng.random() < p_fail / 2:
            # The new image never passes its self-test: the bootloader rolls
            # back silently and no confirmation is ever sent (gateway timeout).
            self.rebooting = True
            return
        self.firmware = url.rsplit("/", 1)[-1]
        self.pending.append({"event": "ota_confirmed"})
        self.rebooting = True


async def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--host", default="localhost")
    ap.add_argument("--port", type=int, default=1883)
    ap.add_argument("--prefix", default="vibesentinel")
    ap.add_argument("--nodes", type=int, default=12)
    ap.add_argument("--period", type=float, default=2.0, help="seconds between windows")
    ap.add_argument("--degrade", type=int, default=2)
    ap.add_argument("--dropouts", action="store_true")
    ap.add_argument("--ota-fail", type=float, default=0.05)
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--duration", type=float, default=0, help="stop after N seconds (0 = forever)")
    a = ap.parse_args()
    rng = random.Random(a.seed)
    nodes = [Node(i, a, random.Random(rng.random())) for i in range(a.nodes)]
    tasks = [asyncio.create_task(n.run(a.host, a.port)) for n in nodes]
    print(f"simulating {a.nodes} nodes ({a.degrade} degrading) on mqtt://{a.host}:{a.port}")
    if a.duration:
        await asyncio.sleep(a.duration)
        for t in tasks:
            t.cancel()
    else:
        await asyncio.gather(*tasks)


if __name__ == "__main__":
    asyncio.run(main())
