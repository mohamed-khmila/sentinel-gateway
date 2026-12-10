"""Configuration from environment variables (12-factor style, Docker-friendly)."""
from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Config:
    mqtt_host: str = "localhost"
    mqtt_port: int = 1883
    mqtt_username: str | None = None
    mqtt_password: str | None = None
    topic_prefix: str = "vibesentinel"
    db_path: str = "sentinel.db"
    http_host: str = "0.0.0.0"
    http_port: int = 8080
    heartbeat_timeout_s: int = 1200
    raw_retention_h: int = 48
    rollup_retention_d: int = 365
    gap_alert_threshold: int = 5

    @staticmethod
    def from_env() -> Config:
        e = os.environ.get
        return Config(
            mqtt_host=e("SG_MQTT_HOST", "localhost"),
            mqtt_port=int(e("SG_MQTT_PORT", "1883")),
            mqtt_username=e("SG_MQTT_USERNAME"),
            mqtt_password=e("SG_MQTT_PASSWORD"),
            topic_prefix=e("SG_TOPIC_PREFIX", "vibesentinel"),
            db_path=e("SG_DB_PATH", "sentinel.db"),
            http_host=e("SG_HTTP_HOST", "0.0.0.0"),
            http_port=int(e("SG_HTTP_PORT", "8080")),
            heartbeat_timeout_s=int(e("SG_HEARTBEAT_TIMEOUT_S", "1200")),
            raw_retention_h=int(e("SG_RAW_RETENTION_H", "48")),
            rollup_retention_d=int(e("SG_ROLLUP_RETENTION_D", "365")),
            gap_alert_threshold=int(e("SG_GAP_ALERT_THRESHOLD", "5")),
        )
