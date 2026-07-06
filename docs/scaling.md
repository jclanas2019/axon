# Kubernetes-style scaling — without Kubernetes

Axon gives you the scaling *patterns* people reach for Kubernetes to get —
replicas, self-healing, load-balancing, autoscaling, health probes — as plain
runtime features and asyncio tasks. No cluster, no Docker, no message broker
required. This is single-node (or single-host) scaling; scaling *across
machines* is a separate, not-yet-wired concern (see the bottom).

| Kubernetes concept | Axon equivalent | Where |
|---|---|---|
| Service / load balancing | **Consumer groups** (queue groups) | runtime |
| ReplicaSet + kubelet | **`WorkerPool`** (self-healing replicas) | `axon_worker.pool` |
| HorizontalPodAutoscaler | **`Autoscaler`** (`ceil(load / target)`) | `axon_worker.pool` |
| Liveness / readiness probes | `/health`, `/ready`, `/metrics` | runtime |
| Rolling update / drain | graceful pool drain | `WorkerPool` |

## 1. Consumer groups — the load-balancing primitive

By default a publish is **broadcast** to every in-scope subscriber. Run three
identical workers and all three handle every event — that is duplication, not
scaling. A **consumer group** fixes this: members that share a group split the
work, so each event is delivered to exactly **one** live member (round-robin,
with failover to the next member if the chosen one's mailbox is full or gone).

A worker joins a group by setting `AXON_WORKER_GROUP` (or the `group=` field on
`AxonWorker`); under the hood it sends a `sys.join_group` control frame after
connecting. Ungrouped subscribers (e.g. a logger/auditor) still see everything.

```bash
# 3 replicas sharing the load of one logical worker:
AXON_WORKER_GROUP=chat-workers axon-worker --app app:worker &
AXON_WORKER_GROUP=chat-workers axon-worker --app app:worker &
AXON_WORKER_GROUP=chat-workers axon-worker --app app:worker &
```

Groups are scoped per tenant, so `chat-workers` in tenant `acme` is independent
of the same name in another tenant.

## 2. `WorkerPool` — replicas + self-healing

`WorkerPool` keeps a desired number of replicas alive in one process, restarting
crashed ones with backoff (the same OTP supervision the SDK uses everywhere) and
draining gracefully on scale-down.

```python
import asyncio
from axon_worker import AxonWorker, Settings, WorkerPool

def build(i: int) -> AxonWorker:
    w = AxonWorker.from_settings(Settings.from_env(), name=f"chat-{i}")
    w.group = "chat-workers"           # replicas share the load

    @w.handler("chat.message.created")
    async def on_chat(event):
        return {"reply": f"handled by {w.name}"}

    return w

async def main():
    pool = WorkerPool(build, size=3, min_size=1, max_size=10)
    await pool.start()
    try:
        await asyncio.Event().wait()   # run until interrupted
    finally:
        await pool.stop()              # graceful drain

asyncio.run(main())
```

`pool.scale(n)` resizes on demand (clamped to `[min_size, max_size]`);
`pool.current_size()` reports the live count.

## 3. `Autoscaler` — HPA-style control loop

`Autoscaler` reads a load signal and resizes the pool with the HPA ratio
`desired = ceil(load / target_per_replica)`, clamped and rate-limited by a
cooldown. The load signal is any callable returning a number — queue depth,
in-flight messages, a gauge scraped from `/metrics`, etc.

```python
from axon_worker import Autoscaler

def current_load() -> float:
    # e.g. total in-flight messages across the system
    return read_inflight_gauge()

scaler = Autoscaler(
    pool,
    current_load,
    target_per_replica=50.0,   # aim for ~50 in-flight per replica
    min_size=1,
    max_size=20,
    interval=2.0,              # evaluate every 2s
    cooldown=10.0,             # wait 10s between resizes
)
await scaler.run(shutdown)     # loop; or call scaler.tick() for one step
```

At 45 in-flight with a target of 10 the pool goes to 5 replicas; a spike to 300
clamps at `max_size`; idle returns to `min_size`.

## 4. Health probes

The runtime already exposes what a supervisor/orchestrator would poll:
`/health` (liveness), `/ready` (readiness — reports the registry is serving),
and `/metrics` (Prometheus: connections, messages out, dropped mailboxes, …). A
process manager, systemd unit, or your `Autoscaler`'s load function can consume
these.

## Honest boundary: single-node vs. multi-node

Everything above scales workers against **one gateway process** — more
concurrency and self-healing, load-balanced across replicas. On a multi-core
host that is real parallelism; on one core it is concurrency (useful for
I/O-bound handlers, which is most worker work).

What this does **not** give you is horizontal scale-out of the **gateway** across
machines: sessions on gateway A cannot yet reach sessions on gateway B, because
the cross-node transport (NATS/JetStream, provisioned in `infra/` but not wired)
is future work (P2-1/P2-2). The registry sharding and parallel fan-out raise the
single-node ceiling; true multi-machine distribution is the remaining lever.
