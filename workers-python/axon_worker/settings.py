"""Typed worker settings loaded from the environment."""

from __future__ import annotations

import os

from pydantic import BaseModel, Field


def _optional_float(value: str | None) -> float | None:
    if value is None or value.strip() == "" or value.strip().lower() == "none":
        return None
    return float(value)


class Settings(BaseModel):
    """Validated configuration for an :class:`~axon_worker.runtime.AxonWorker`."""

    name: str = "axon-python-worker-1"
    websocket_url: str = "ws://127.0.0.1:8080/ws"
    auth_token: str | None = None
    max_concurrency: int = Field(default=16, ge=1)
    handler_timeout: float | None = 30.0
    dead_letter_topic: str = "worker.dead_letter"
    group: str | None = None
    subset: str | None = None
    heartbeat_interval: float = 3.0
    log_level: str = "INFO"

    @classmethod
    def from_env(cls) -> Settings:
        env = os.environ
        return cls(
            name=env.get("PYTHON_WORKER_NAME", "axon-python-worker-1"),
            websocket_url=env.get("AXON_WS_URL", "ws://127.0.0.1:8080/ws"),
            auth_token=env.get("AXON_AUTH_TOKEN") or None,
            max_concurrency=int(env.get("AXON_MAX_CONCURRENCY", "16")),
            handler_timeout=_optional_float(env.get("AXON_HANDLER_TIMEOUT", "30")),
            dead_letter_topic=env.get("AXON_DEAD_LETTER_TOPIC", "worker.dead_letter"),
            group=env.get("AXON_WORKER_GROUP") or None,
            subset=env.get("AXON_WORKER_SUBSET") or None,
            heartbeat_interval=float(env.get("AXON_HEARTBEAT_SECS", "3")),
            log_level=env.get("AXON_LOG_LEVEL", "INFO"),
        )
