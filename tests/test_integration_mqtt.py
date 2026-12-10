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
    # No config file on purpose: Ubuntu's AppArmor profile for mosquitto forbids
    # reading files outside /etc/mosquitto, and without one mosquitto 2.x runs
    # in "local only" mode (loopback, anonymous allowed), which is what we want.
    log = tmp_path / "mosquitto.log"
    with log.open("w") as out:
        proc = subprocess.Popen(["mosquitto", "-v", "-p", str(port)], stdout=out, stderr=subprocess.STDOUT)
    deadline = time.time() + 5
    while True:
        try:
            socket.create_connection(("127.0.0.1", port), 0.2).close()
            break
        except OSError:
            if time.time() > deadline or proc.poll() is not None:
                proc.kill()
                pytest.fail(f"mosquitto did not start:\n{log.read_text()}")
            time.sleep(0.05)
    yield port, log
    proc.terminate()
    proc.wait(5)


async def wait_for(cond, timeout: float, what: str, log: Path) -> None:
    deadline = time.monotonic() + timeout
    while not cond():
        if time.monotonic() > deadline:
            raise AssertionError(f"timed out waiting for {what}; broker log:\n{log.read_text()[-4000:]}")
        await asyncio.sleep(0.05)


def test_fleet_end_to_end(broker):
    broker, log = broker

    async def scenario():
        cfg = Config(mqtt_host="127.0.0.1", mqtt_port=broker)
        gw = Gateway(cfg, Store(":memory:"))
        bridge = MqttBridge(cfg, gw)
        args = Namespace(prefix="vibesentinel", period=0.05, degrade=0, dropouts=False, ota_fail=0.0,
                         host="127.0.0.1", port=broker)
        import random
        nodes = [Node(i, args, random.Random(i)) for i in range(4)]
        tasks = [asyncio.create_task(bridge.run())]
        await wait_for(lambda: bridge.connected, 10, "the gateway to connect", log)
        await asyncio.sleep(0.2)  # let the subscription settle
        tasks += [asyncio.create_task(n.run("127.0.0.1", broker)) for n in nodes]
        await wait_for(lambda: len(gw.fleet.devices) == 4 and gw.store.stats().raw_rows > 100, 15,
                       "4 devices and 100 records", log)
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
