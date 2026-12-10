"""Entry point: ``python -m gateway``."""
from __future__ import annotations

import asyncio
import contextlib
import logging

import uvicorn

from .api import create_app
from .bus import EventBus
from .config import Config
from .mqtt import MqttBridge
from .service import Gateway
from .store import Store


async def periodic(gw: Gateway) -> None:
    n = 0
    while True:
        await asyncio.sleep(5)
        gw.tick()
        n += 1
        if n % 720 == 0:  # hourly
            raw, roll = gw.housekeeping()
            logging.getLogger("sentinel").info("retention: deleted %d raw rows, %d roll-ups", raw, roll)


async def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(name)s: %(message)s")
    cfg = Config.from_env()
    gw = Gateway(cfg, Store(cfg.db_path, cfg.raw_retention_h, cfg.rollup_retention_d), EventBus())
    bridge = MqttBridge(cfg, gw)
    server = uvicorn.Server(uvicorn.Config(create_app(gw, bridge), host=cfg.http_host, port=cfg.http_port,
                                           log_level="warning"))
    tasks = [asyncio.create_task(bridge.run()), asyncio.create_task(periodic(gw))]
    try:
        await server.serve()
    finally:
        for t in tasks:
            t.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await t


if __name__ == "__main__":
    asyncio.run(main())
