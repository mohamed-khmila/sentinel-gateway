import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from gateway.config import Config  # noqa: E402
from gateway.service import Gateway  # noqa: E402
from gateway.store import Store  # noqa: E402

T0 = 1_765_400_000_000  # 2025-12-10, a synchronised Unix time in ms


class FakeClock:
    def __init__(self, start: int = T0):
        self.t = start

    def __call__(self) -> int:
        return self.t

    def advance(self, seconds: float) -> None:
        self.t += int(seconds * 1000)


def telemetry(dev="vs-000001", seq=1, ts=T0, state="normal", hidx=0.5, score=0.05, rms=0.03):
    return json.dumps({
        "dev": dev, "seq": seq, "ts": ts, "state": state, "score": score, "hidx": hidx, "thr": 1.2755,
        "f": {"rms": rms, "crest": 3.1, "kurtosis": -0.8, "skewness": 0.01,
              "band0": 0.7, "band1": 0.1, "band2": 0.04, "band3": 0.16},
    }).encode()


@pytest.fixture
def clock():
    return FakeClock()


@pytest.fixture
def gw(clock):
    g = Gateway(Config(), Store(":memory:"), clock=clock)
    g.sent = []
    g.send_command = lambda dev, payload: g.sent.append((dev, payload))
    return g
