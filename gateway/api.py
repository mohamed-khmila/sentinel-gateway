"""HTTP API and live dashboard (FastAPI).

Endpoints:
  GET  /api/overview                 fleet summary, store statistics
  GET  /api/devices                  all devices with liveness and sparkline
  GET  /api/devices/{dev}/history    raw records (?hours=6) or hourly roll-ups (?rollup=1)
  GET  /api/alerts                   open and recently closed alerts
  POST /api/alerts/{id}/ack          acknowledge an alert
  GET  /api/rollouts                 all rollouts
  POST /api/rollouts                 start a staged OTA rollout
  POST /api/rollouts/{id}/abort      stop a rollout
  GET  /api/stream                   Server-Sent Events: telemetry, events, alerts
  GET  /healthz                      liveness probe for Docker / Kubernetes
"""
from __future__ import annotations

import asyncio
import pathlib
from typing import Any

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from . import __version__
from .rollout import RolloutPlan
from .service import Gateway

DASHBOARD = pathlib.Path(__file__).resolve().parent.parent / "dashboard"


class RolloutRequest(BaseModel):
    url: str
    version: str = Field(min_length=1, max_length=32)
    waves: list[float] = [0.1, 0.5, 1.0]
    max_failure_ratio: float = 0.2
    wave_timeout_s: int = Field(600, ge=10)
    soak_s: int = Field(120, ge=0)
    devices: list[str] | None = None


def create_app(gw: Gateway, mqtt_status: Any = None) -> FastAPI:
    app = FastAPI(title="sentinel-gateway", version=__version__)

    @app.get("/healthz")
    def healthz() -> dict[str, Any]:
        return {"ok": True, "mqtt": bool(getattr(mqtt_status, "connected", False)), "version": __version__}

    @app.get("/api/overview")
    def overview() -> dict[str, Any]:
        return gw.overview()

    @app.get("/api/devices")
    def devices() -> list[dict[str, Any]]:
        return gw.fleet.snapshot(gw.clock())

    @app.get("/api/devices/{dev}/history")
    def history(dev: str, hours: float = 6, rollup: bool = False) -> list[dict[str, Any]]:
        if dev not in gw.fleet.devices:
            raise HTTPException(404, "unknown device")
        since = gw.clock() - int(hours * 3_600_000)
        return gw.store.hourly(dev, since) if rollup else gw.store.history(dev, since)

    @app.get("/api/alerts")
    def alerts() -> dict[str, Any]:
        return {"open": gw.alerts.open_alerts(), "closed": gw.alerts.recent_closed()}

    @app.post("/api/alerts/{alert_id}/ack")
    def ack(alert_id: int) -> dict[str, bool]:
        if not gw.alerts.acknowledge(alert_id):
            raise HTTPException(404, "no open alert with that id")
        return {"ok": True}

    @app.get("/api/rollouts")
    def rollouts() -> list[dict[str, Any]]:
        return [r.to_dict() for r in sorted(gw.rollouts.values(), key=lambda r: -r.id)]

    @app.post("/api/rollouts", status_code=201)
    def start(req: RolloutRequest) -> dict[str, Any]:
        plan = RolloutPlan(req.url, req.version, req.waves, req.max_failure_ratio, req.wave_timeout_s, req.soak_s)
        try:
            return gw.start_rollout(plan, req.devices).to_dict()
        except ValueError as exc:
            raise HTTPException(400, str(exc)) from exc

    @app.post("/api/rollouts/{rid}/abort")
    def abort(rid: int) -> dict[str, Any]:
        r = gw.rollouts.get(rid)
        if r is None:
            raise HTTPException(404, "unknown rollout")
        r.abort()
        return r.to_dict()

    @app.get("/api/stream")
    async def stream() -> StreamingResponse:
        q = gw.bus.subscribe()

        async def gen() -> Any:
            try:
                yield "retry: 3000\n\n"
                while True:
                    try:
                        yield await asyncio.wait_for(q.get(), timeout=15)
                    except TimeoutError:
                        yield ": keep-alive\n\n"  # stops proxies from closing an idle stream
            finally:
                gw.bus.unsubscribe(q)

        return StreamingResponse(gen(), media_type="text/event-stream",
                                 headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})

    if DASHBOARD.is_dir():
        app.mount("/static", StaticFiles(directory=DASHBOARD), name="static")

        @app.get("/")
        def index() -> FileResponse:
            return FileResponse(DASHBOARD / "index.html")

    return app
