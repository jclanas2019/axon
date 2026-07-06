"""OTP-style supervision for async children.

Mirrors the Rust `supervisor` module: run a child coroutine, restart it with
exponential backoff on failure, and escalate if it flaps beyond a restart
intensity limit.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

log = logging.getLogger("axon.supervisor")

# A child receives its generation number and runs until it returns or raises.
ChildFactory = Callable[[int], Awaitable[None]]


@dataclass
class RestartPolicy:
    max_restarts: int = 5
    within: float = 10.0
    base_backoff: float = 0.1
    max_backoff: float = 5.0


async def supervise(
    name: str,
    child: ChildFactory,
    policy: RestartPolicy | None = None,
) -> None:
    """Run ``child`` under one-for-one supervision.

    Returns normally if the child returns normally. Raises ``RuntimeError`` if
    the child exceeds the restart intensity. Cancellation propagates.
    """
    policy = policy or RestartPolicy()
    restarts: list[float] = []
    generation = 0

    while True:
        try:
            await child(generation)
            log.info("child %s finished normally; supervisor stopping", name)
            return
        except asyncio.CancelledError:
            log.info("child %s cancelled; supervisor stopping", name)
            raise
        except Exception:
            log.exception("child %s crashed (generation %d)", name, generation)

        now = time.monotonic()
        restarts = [t for t in restarts if now - t <= policy.within]
        restarts.append(now)

        if len(restarts) > policy.max_restarts:
            log.error("child %s exceeded restart intensity; escalating", name)
            raise RuntimeError(f"supervisor '{name}' exceeded restart intensity")

        backoff = _backoff_with_jitter(policy, len(restarts))
        log.warning(
            "restarting child %s in %.2fs (restart %d/%d)",
            name,
            backoff,
            len(restarts),
            policy.max_restarts,
        )
        await asyncio.sleep(backoff)
        generation += 1


def _backoff_with_jitter(policy: RestartPolicy, attempt: int) -> float:
    exp = policy.base_backoff * (2 ** max(0, attempt - 1))
    capped = min(exp, policy.max_backoff)
    jitter = (time.monotonic_ns() % 1_000_000) / 1_000_000 * (capped / 2)
    return capped + jitter
