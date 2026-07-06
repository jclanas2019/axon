"""Tests for the Kubernetes-style scaling primitives (no Kubernetes).

Async bodies are driven with ``asyncio.run`` to match the rest of the suite.
"""

from __future__ import annotations

import asyncio

from axon_worker import Autoscaler, RestartPolicy, WorkerPool


class FakeReplica:
    """Runs until its shutdown event is set; can crash a fixed number of times
    first to exercise self-healing."""

    def __init__(self, crashes_before_stable: int = 0) -> None:
        self.starts = 0
        self._remaining_crashes = crashes_before_stable

    async def serve_forever(self, shutdown: asyncio.Event | None = None) -> None:
        self.starts += 1
        if self._remaining_crashes > 0:
            self._remaining_crashes -= 1
            raise RuntimeError("boom")
        assert shutdown is not None
        await shutdown.wait()


def test_pool_starts_desired_size():
    async def body() -> None:
        pool = WorkerPool(lambda i: FakeReplica(), size=3, max_size=10)
        await pool.start()
        assert pool.current_size() == 3
        await pool.stop()
        assert pool.current_size() == 0

    asyncio.run(body())


def test_pool_scales_up_and_down():
    async def body() -> None:
        pool = WorkerPool(lambda i: FakeReplica(), size=1, max_size=8)
        await pool.start()
        assert await pool.scale(5) == 5
        assert await pool.scale(2) == 2
        await pool.stop()

    asyncio.run(body())


def test_pool_clamps_to_bounds():
    async def body() -> None:
        pool = WorkerPool(lambda i: FakeReplica(), size=1, min_size=2, max_size=4)
        await pool.start()
        assert pool.current_size() == 2  # clamped up to min
        assert await pool.scale(99) == 4  # clamped down to max
        assert await pool.scale(0) == 2  # clamped up to min
        await pool.stop()

    asyncio.run(body())


def test_pool_self_heals_crashed_replica():
    async def body() -> None:
        replicas: list[FakeReplica] = []

        def factory(_i: int) -> FakeReplica:
            r = FakeReplica(crashes_before_stable=2)
            replicas.append(r)
            return r

        policy = RestartPolicy(max_restarts=10, base_backoff=0.001, max_backoff=0.01)
        pool = WorkerPool(factory, size=1, max_size=2, restart_policy=policy)
        await pool.start()
        # Poll until the replica has restarted through both crashes (2 crashes +
        # a stable run = 3 serve_forever entries), rather than sleeping a fixed
        # time (which is flaky under load).
        for _ in range(400):
            if replicas and replicas[0].starts >= 3:
                break
            await asyncio.sleep(0.005)
        assert pool.current_size() == 1
        assert replicas[0].starts >= 3  # 2 crashes + a stable run
        await pool.stop()

    asyncio.run(body())


def test_autoscaler_scales_with_load():
    async def body() -> None:
        pool = WorkerPool(lambda i: FakeReplica(), size=1, min_size=1, max_size=10)
        await pool.start()
        load = {"value": 0.0}
        scaler = Autoscaler(
            pool,
            lambda: load["value"],
            target_per_replica=10.0,
            min_size=1,
            max_size=10,
            cooldown=0.0,
        )
        load["value"] = 45.0  # ceil(45/10) = 5
        assert await scaler.tick() == 5
        load["value"] = 200.0  # clamp at max
        assert await scaler.tick() == 10
        load["value"] = 0.0  # idle -> min
        assert await scaler.tick() == 1
        await pool.stop()

    asyncio.run(body())


def test_autoscaler_respects_cooldown():
    async def body() -> None:
        pool = WorkerPool(lambda i: FakeReplica(), size=1, min_size=1, max_size=10)
        await pool.start()
        scaler = Autoscaler(
            pool,
            lambda: 90.0,
            target_per_replica=10.0,
            min_size=1,
            max_size=10,
            cooldown=60.0,
        )
        assert await scaler.tick() == 9  # first change allowed
        scaler._load = lambda: 0.0  # type: ignore[method-assign]
        assert await scaler.tick() == 9  # cooldown holds the size
        await pool.stop()

    asyncio.run(body())
