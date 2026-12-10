"""Wire formats published by VibeSentinel nodes, validated with pydantic.

The firmware's JSON encoder is hand-written C (``vs_record_to_json``), so the
gateway treats every payload as untrusted input: unknown states, missing
features or absurd values are rejected at the edge instead of polluting the
time-series store. Example telemetry payload::

    {"dev":"vs-a1b2c3","seq":412,"ts":1765400000000,"state":"warning",
     "score":0.8123,"hidx":1.2011,"thr":1.2755,
     "f":{"rms":0.0412,"crest":5.12,"kurtosis":2.31,"skewness":0.08,
          "band0":0.61,"band1":0.09,"band2":0.05,"band3":0.25}}
"""
from __future__ import annotations

from enum import StrEnum

from pydantic import BaseModel, ConfigDict, Field

FEATURES = ("rms", "crest", "kurtosis", "skewness", "band0", "band1", "band2", "band3")


class HealthState(StrEnum):
    COMMISSIONING = "commissioning"
    NORMAL = "normal"
    WARNING = "warning"
    ALARM = "alarm"

    @property
    def severity(self) -> int:
        """Ordering used for alerting: higher is worse."""
        return {"commissioning": 0, "normal": 0, "warning": 1, "alarm": 2}[self.value]


class Features(BaseModel):
    model_config = ConfigDict(extra="forbid")
    rms: float | None = Field(ge=0)
    crest: float | None = Field(ge=0)
    kurtosis: float | None
    skewness: float | None
    band0: float | None = Field(ge=0, le=1)
    band1: float | None = Field(ge=0, le=1)
    band2: float | None = Field(ge=0, le=1)
    band3: float | None = Field(ge=0, le=1)


class Telemetry(BaseModel):
    """One analysed vibration window (topic ``<prefix>/<dev>/telemetry``)."""

    model_config = ConfigDict(populate_by_name=True)
    dev: str = Field(min_length=1, max_length=32, pattern=r"^[A-Za-z0-9_-]+$")
    seq: int = Field(ge=0, lt=2**32)
    ts: int = Field(ge=0, description="Unix ms, or node uptime ms before SNTP sync")
    state: HealthState
    score: float | None = Field(ge=0)
    health_index: float | None = Field(alias="hidx", ge=0)
    threshold: float | None = Field(alias="thr", gt=0)
    f: Features


class NodeEvent(BaseModel):
    """State changes and OTA progress (topic ``<prefix>/<dev>/event``)."""

    model_config = ConfigDict(extra="allow")
    event: str = Field(min_length=1, max_length=32)
    state: HealthState | None = None
    seq: int | None = None
    url: str | None = None
    err: str | None = None
