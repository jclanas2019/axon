"""Worker runner: load a developer-defined :class:`AxonWorker` and serve it.

The SDK ships this generic runner; it never defines application handlers itself.
Point it at your worker instance with an import string ``"module:attr"`` via the
``--app`` flag or the ``AXON_WORKER_APP`` environment variable, exactly like an
ASGI server loads ``app:app``::

    AXON_WORKER_APP=app:worker axon-worker
    # or
    axon-worker --app app:worker
"""

from __future__ import annotations

import argparse
import asyncio
import importlib
import logging
import os
import signal

from .runtime import AxonWorker
from .settings import Settings

log = logging.getLogger("axon.worker")


def load_worker(import_string: str) -> AxonWorker:
    """Resolve ``"module:attr"`` to an :class:`AxonWorker` instance."""
    if ":" not in import_string:
        raise ValueError(f"invalid app reference {import_string!r}; expected 'module:attribute'")
    module_name, _, attr = import_string.partition(":")
    module = importlib.import_module(module_name)
    worker = getattr(module, attr)
    if not isinstance(worker, AxonWorker):
        raise TypeError(f"{import_string!r} resolved to {type(worker).__name__}, not AxonWorker")
    return worker


async def run(worker: AxonWorker) -> None:
    """Serve a worker until SIGINT/SIGTERM, supervising its connection."""
    shutdown = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, shutdown.set)
        except NotImplementedError:  # e.g. Windows event loops
            pass
    await worker.serve_forever(shutdown)


def cli() -> None:
    """Console-script entry point (``axon-worker``)."""
    parser = argparse.ArgumentParser(prog="axon-worker", description="Run an Axon worker.")
    parser.add_argument(
        "--app",
        default=os.getenv("AXON_WORKER_APP"),
        help="import string of your AxonWorker instance, e.g. 'app:worker' "
        "(or set AXON_WORKER_APP)",
    )
    args = parser.parse_args()

    settings = Settings.from_env()
    logging.basicConfig(
        level=settings.log_level,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )

    if not args.app:
        parser.error(
            "no worker specified. Pass --app module:attr or set AXON_WORKER_APP. "
            "See examples/python-worker for a template."
        )

    worker = load_worker(args.app)
    asyncio.run(run(worker))


if __name__ == "__main__":
    cli()
