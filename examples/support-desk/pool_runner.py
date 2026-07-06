"""Alternative runner: manage the triage group with a self-healing pool.

Instead of launching N ``axon-worker`` processes, run several triage replicas in
one process via :class:`WorkerPool` (self-healing) and resize them with an
:class:`Autoscaler`. Reuses the classifier from ``triage.py``.

    AXON_AUTH_TOKEN=triage-tok AXON_WORKER_GROUP=triage python pool_runner.py
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any

from axon_worker import Autoscaler, AxonEvent, AxonWorker, Settings, WorkerPool

from triage import _REPLIES, classify

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")


def build_replica(index: int) -> AxonWorker:
    worker = AxonWorker.from_settings(Settings.from_env(), name=f"triage-pool-{index}")
    worker.group = "triage"  # all replicas share the load

    @worker.handler("support.message.created")
    async def handle(event: AxonEvent) -> dict[str, Any]:
        text = str(event.payload.get("text", "")).strip()
        if not text:
            raise ValueError("empty support message")
        category, priority = classify(text)
        return {
            "category": category,
            "priority": priority,
            "suggested_reply": _REPLIES[category],
            "handled_by": worker.name,
            "customer": event.source,
            "text": text,
        }

    return worker


async def main() -> None:
    pool = WorkerPool(build_replica, size=2, min_size=1, max_size=6, name="triage")
    await pool.start()

    # Demo autoscaler. Replace `current_load` with a real signal — e.g. scrape
    # in-flight/queue depth from the runtime's /metrics endpoint.
    inflight = {"value": 0.0}
    scaler = Autoscaler(
        pool,
        lambda: inflight["value"],
        target_per_replica=5.0,
        min_size=1,
        max_size=6,
        interval=2.0,
        cooldown=3.0,
    )

    shutdown = asyncio.Event()
    try:
        await scaler.run(shutdown)
    finally:
        await pool.stop()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
