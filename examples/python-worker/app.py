"""Template Axon worker. Copy this directory to start your own worker.

Run it against a local gateway:

    pip install -e ../../workers-python          # the SDK (or: pip install axon-worker)
    AXON_WS_URL=ws://127.0.0.1:8080/ws axon-worker --app app:worker
"""

from __future__ import annotations

from typing import Any

from axon_worker import AxonEvent, AxonWorker, Settings

# Configure the worker from the environment; then attach your handlers.
worker = AxonWorker.from_settings(Settings.from_env(), name="example-worker")


@worker.handler("chat.message.created")
async def on_chat(event: AxonEvent) -> dict[str, Any]:
    # Your intelligence goes here (call a model, a DB, a tool, ...).
    return {
        "handled_by": worker.name,
        "original_event_id": event.event_id,
        "echo": event.payload,
    }


@worker.handler("*")
async def observe(event: AxonEvent) -> None:
    # Catch-all: observe everything else without emitting a response.
    return None
