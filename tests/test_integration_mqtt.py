"""Integration test against a real Mosquitto broker and simulated nodes.

Starts ``mosquitto`` on a free port if the binary is available (CI installs
it); otherwise the test is skipped. Runs the real MQTT bridge, the real
gateway and four simulated nodes for a few seconds, then checks the result.
"""
import asyncio
import shutil
import socket
import subprocess
import sys
import time
from argparse import Namespace
from pathlib import Path

import pytest

from gateway.config import Config
from gateway.mqtt import MqttBridge
from gateway.rollout import RolloutPlan
from gateway.service import Gateway
from gateway.store import Store

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "simulator"))
from fleet_sim import Node  # noqa: E402

pytestmark = pytest.mark.skipif(shutil.which("mosquitto") is None, reason="mosquitto not installed")


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture
def broker(tmp_path):
    port = free_port()
    conf = tmp_path / "m.conf"
    conf.write_text(f"listener {port} 127.0.0.1\nallow_anonymous true\n")
    proc = subprocess.Popen(["mosquitto", "-c", str(conf)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    deadline = time.time() + 5
    while time.time() < deadline:
        try:
            socket.create_connection(("127.0.0.1", port), 0.2).close()
            break
        except OSError:
            time.sleep(0.05)
    yield port
    proc.terminate()
    proc.wait(5)


def test_fleet_end_to_end(broker):
    async def scenario():
        cfg = Config(mqtt_host="127.0.0.1", mqtt_port=broker)
        gw = Gateway(cfg, Store(":memory:"))
        bridge = MqttBridge(cfg, gw)
        args = Namespace(prefix="vibesentinel", period=0.05, degrade=0, dropouts=False, ota_fail=0.0,
                         host="127.0.0.1", port=broker)
        import random
        nodes = [Node(i, args, random.Random(i)) for i in range(4)]
        tasks = [asyncio.create_task(bridge.run())]
        await asyncio.sleep(0.5)
        tasks += [asyncio.create_task(n.run("127.0.0.1", broker)) for n in nodes]
        await asyncio.sleep(4)
        assert len(gw.fleet.devices) == 4
        assert gw.store.stats().raw_rows > 100
        assert gw.rejected == 0
        # Staged rollout over the real broker: every node confirms.
        r = gw.start_rollout(RolloutPlan("https://fw.example.com/vs-1.1.0.bin", "1.1.0", waves=[0.25, 1.0],
                                         soak_s=0, wave_timeout_s=30))
        for _ in range(150):
            gw.tick()
            if r.state.value in ("completed", "halted"):
                break
            await asyncio.sleep(0.1)
        for t in tasks:
            t.cancel()
        return gw, r

    gw, r = asyncio.run(scenario())
    assert r.state.value == "completed", r.to_dict()
    assert r.counts()["confirmed"] == 4
