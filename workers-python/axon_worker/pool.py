"""Kubernetes-style scaling for Axon workers — without Kubernetes.

Two small pieces, built on the same OTP supervision the rest of the SDK uses:

* :class:`WorkerPool` is the analogue of a *ReplicaSet* + kubelet: it keeps a
  desired number of worker replicas alive, self-healing crashed ones with
  backoff, and draining replicas gracefully when scaled down. Replicas that
  share a consumer group split the load (one member per event) rather than each
  processing everything, so adding replicas adds throughput.

* :class:`Autoscaler` is the analogue of a *HorizontalPodAutoscaler*: a control
  loop that reads a load signal and resizes the pool with the HPA ratio
  ``desired = ceil(load / target_per_replica)``, clamped to ``[min, max]`` and
  rate-limited by a cooldown.

None of this needs Kubernetes, Docker, or a message broker: it runs as ordinary
asyncio tasks in one process (or one per host), scaling workers against a single
Axon gateway. Horizontal scale-out *across* machines is a separate concern that
needs the (not-yet-wired) NATS transport.
"""

from __future__ import annotations

import asyncio
import inspect
import logging
import math
import time
from collections.abc import Awaitable, Callable
from typing import Protocol

from .supervisor import RestartPolicy, supervise

log = logging.getLogger("axon.pool")


class Replica(Protocol):
    """Anything the pool can run: an :class:`~axon_worker.runtime.AxonWorker`
    satisfies this structurally."""

    async def serve_forever(self, shutdown: asyncio.Event | None = None) -> None: ...


ReplicaFactory = Callable[[int], Replica]
LoadSignal = Callable[[], float] | Callable[[], Awaitable[float]]


class _Handle:
    __slots__ = ("task", "shutdown")

    def __init__(self, task: asyncio.Task[None], shutdown: asyncio.Event) -> None:
        self.task = task
        self.shutdown = shutdown


class WorkerPool:
    """Maintain a desired number of self-healing worker replicas."""

    def __init__(
        self,
        factory: ReplicaFactory,
        size: int = 1,
        *,
        min_size: int = 0,
        max_size: int = 32,
        restart_policy: RestartPolicy | None = None,
        drain_timeout: float = 10.0,
        name: str = "pool",
    ) -> None:
        if min_size < 0 or max_size < min_size:
            raise ValueError("require 0 <= min_size <= max_size")
        self._factory = factory
        self._min = min_size
        self._max = max_size
        self._policy = restart_policy or RestartPolicy()
        self._drain_timeout = drain_timeout
        self._name = name
        self._desired = self._clamp(size)
        self._replicas: dict[int, _Handle] = {}
        self._next_index = 0
        self._lock = asyncio.Lock()

    def _clamp(self, n: int) -> int:
        return max(self._min, min(self._max, n))

    def current_size(self) -> int:
        """Number of replicas currently running."""
        return len(self._replicas)

    async def start(self) -> None:
        """Launch the initial desired number of replicas."""
        await self.scale(self._desired)

    async def scale(self, target: int) -> int:
        """Resize to ``target`` replicas (clamped). Returns the new size."""
        target = self._clamp(target)
        async with self._lock:
            self._desired = target
            while len(self._replicas) < target:
                self._spawn_one()
            while len(self._replicas) > target:
                await self._drain_one()
            return len(self._replicas)

    async def stop(self) -> None:
        """Gracefully drain every replica."""
        async with self._lock:
            while self._replicas:
                await self._drain_one()

    def _spawn_one(self) -> None:
        index = self._next_index
        self._next_index += 1
        shutdown = asyncio.Event()
        replica = self._factory(index)

        async def child(_gen: int) -> None:
            await replica.serve_forever(shutdown)

        task = asyncio.ensure_future(
            supervise(f"{self._name}-{index}", child, self._policy)
        )
        self._replicas[index] = _Handle(task, shutdown)
        log.info("[%s] replica %d started (size=%d)", self._name, index, len(self._replicas))

    async def _drain_one(self) -> None:
        # Remove the highest-index replica: signal graceful shutdown, then wait.
        index = max(self._replicas)
        handle = self._replicas.pop(index)
        handle.shutdown.set()
        try:
            await asyncio.wait_for(handle.task, timeout=self._drain_timeout)
        except asyncio.TimeoutError:
            log.warning("[%s] replica %d did not drain in time; cancelling", self._name, index)
            handle.task.cancel()
            try:
                await handle.task
            except (asyncio.CancelledError, Exception):  # noqa: BLE001
                pass
        except asyncio.CancelledError:
            raise
        except Exception:  # noqa: BLE001
            # A replica that escalated past its restart intensity surfaces here.
            log.exception("[%s] replica %d exited with error during drain", self._name, index)
        log.info("[%s] replica %d drained (size=%d)", self._name, index, len(self._replicas))


class Autoscaler:
    """HPA-style control loop resizing a :class:`WorkerPool` from a load signal."""

    def __init__(
        self,
        pool: WorkerPool,
        load: LoadSignal,
        *,
        target_per_replica: float,
        min_size: int,
        max_size: int,
        interval: float = 2.0,
        cooldown: float = 5.0,
    ) -> None:
        if target_per_replica <= 0:
            raise ValueError("target_per_replica must be > 0")
        if min_size < 0 or max_size < max(1, min_size):
            raise ValueError("require 0 <= min_size <= max_size and max_size >= 1")
        self._pool = pool
        self._load = load
        self._target = target_per_replica
        self._min = min_size
        self._max = max_size
        self._interval = interval
        self._cooldown = cooldown
        self._last_change = 0.0

    async def _read_load(self) -> float:
        result = self._load()
        if inspect.isawaitable(result):
            return float(await result)
        return float(result)

    def _desired_for(self, load: float) -> int:
        if load <= 0:
            return self._min
        return max(self._min, min(self._max, math.ceil(load / self._target)))

    async def tick(self) -> int:
        """Run one control step. Returns the pool size after the step."""
        load = await self._read_load()
        desired = self._desired_for(load)
        current = self._pool.current_size()
        if desired != current and (time.monotonic() - self._last_change) >= self._cooldown:
            log.info(
                "autoscaler: load=%.2f target/replica=%.2f -> scaling %d->%d",
                load,
                self._target,
                current,
                desired,
            )
            await self._pool.scale(desired)
            self._last_change = time.monotonic()
        return self._pool.current_size()

    async def run(self, shutdown: asyncio.Event | None = None) -> None:
        """Loop, evaluating the pool size every ``interval`` seconds."""
        shutdown = shutdown or asyncio.Event()
        # First step is immediate and ignores cooldown.
        self._last_change = time.monotonic() - self._cooldown
        while not shutdown.is_set():
            try:
                await self.tick()
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001
                log.exception("autoscaler tick failed")
            try:
                await asyncio.wait_for(shutdown.wait(), timeout=self._interval)
            except asyncio.TimeoutError:
                pass
