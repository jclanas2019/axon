# Service mesh — Envoy/Istio-homologous traffic management

Axon brings the **data-plane primitives** of a service mesh to its own message
routing. It is **not** an HTTP/gRPC sidecar mesh: it does not intercept arbitrary
traffic between pods, and it doesn't replace Envoy for a Kubernetes microservices
estate. Instead, the same concepts — service identity, discovery, load
balancing, traffic splitting, outlier detection, retries, and authorization —
are applied to delivery between Axon *services*, where a **service is a consumer
group** and its **endpoints are the group members**.

| Envoy / Istio | Axon equivalent |
|---|---|
| Service / cluster | Consumer group (`AXON_WORKER_GROUP`) |
| Endpoints | Group members (worker replicas) |
| Subsets (`DestinationRule`) | Member `subset` label (`AXON_WORKER_SUBSET`) |
| Weighted routing (`VirtualService`) | `sys.mesh_route` / `Router::mesh_set_route` |
| Load balancing | Round-robin across a service's members |
| Outlier detection / circuit breaking | Eject a member after repeated delivery failures |
| Retries | Fail over to the next endpoint, up to a retry budget |
| Service identity / mTLS | Principals (token identity); wss/mTLS is future work |
| AuthorizationPolicy | Tenant + scope rules (`may_reach`) |
| Telemetry | Prometheus `/metrics` |

Implementation: `runtime-rust/src/mesh.rs` (the policy engine) applied on the
group-delivery path in `registry.rs`.

## Weighted subset routing (canary / blue-green)

Give workers a subset label and split traffic by weight.

Run two versions of a worker in the same group, different subsets:

```
AXON_WORKER_GROUP=triage AXON_WORKER_SUBSET=v1 python3 -m axon_worker.app --app triage:worker
AXON_WORKER_GROUP=triage AXON_WORKER_SUBSET=v2 python3 -m axon_worker.app --app triage:worker
```

Then push a route (admin only) — send 90% to v1, 10% to v2:

```json
{ "topic": "sys.mesh_route", "service": "triage", "weights": { "v1": 90, "v2": 10 } }
```

Delivery for `triage` now lands ~90% on v1 members, ~10% on v2, chosen per
message. Shift the weights live to ramp the canary; send empty weights to clear
the route (plain round-robin). Programmatically: `router.mesh_set_route("triage",
vec![("v1".into(), 90), ("v2".into(), 10)])`.

## Outlier detection & retries

Independent of routing, every group delivery is protected:

- **Retry budget** — if the chosen endpoint's mailbox is full or gone, delivery
  fails over to the next planned endpoint (default up to 3 attempts).
- **Outlier ejection** — an endpoint that fails N consecutive deliveries
  (default 5) is ejected from rotation for a cooldown (default 10s), then
  allowed back. A success resets its failure streak.

Defaults live in `MeshConfig`; the route table and health are per-runtime.

## What's verified

- The policy engine (`mesh.rs`) has unit tests for weighted splitting, outlier
  ejection, cooldown recovery, streak reset, and retry-budget fallback.
- End-to-end through the real `Router`: `mesh_weighted_subset_routing` registers
  v1/v2 members, sets an 80/20 route, publishes 100 messages, and asserts the
  ~80/20 split — proving subsets flow from `sys.join_group` → directory →
  `mesh.plan` → weighted delivery.

## Scope and honesty

This is a **message-layer** mesh. It does not do L7 HTTP parsing, gRPC status
handling, or transparent sidecar interception; those belong to Envoy in an HTTP
mesh. It also currently governs **single-node** delivery — cross-node weighted
routing over the NATS transport (see `nats-clustering.md`) is a natural next
step, as is topic-level authorization policy (a richer `AuthorizationPolicy`
analogue) and mTLS/wss for transport identity.
