# Multi-node clustering with NATS

Axon runs on a single node by default. NATS turns several runtime instances into
one logical cluster: a client connected to node A can exchange events with a
client (or worker) connected to node B, transparently.

## How it works

Delivery goes through a small seam — the `ClusterTransport` trait
(`src/transport.rs`):

- **Outbound.** When a session publishes, the runtime does its normal local
  fan-out *and* forwards the event to the transport, scoped to the tenant.
- **Inbound.** Each node subscribes to the cluster and injects events from other
  nodes into its own local fan-out (`Router::inject_remote`), preserving tenant
  scope.
- **Loop prevention is structural.** `publish` forwards; `inject_remote` does
  not. Each envelope also carries the origin node id, so a broker echo of your
  own publish is dropped.

The default `LocalTransport` is a no-op (single node). `NatsTransport`
(`src/transport_nats.rs`, `--features nats`) implements the same trait over NATS
core pub/sub: envelopes are published on `axon.cluster.<tenant>` and each node
subscribes to `axon.cluster.*`.

## Enabling it

NATS clustering is behind the `nats` cargo feature, which **requires Cargo ≥ 1.85**
(async-nats pulls edition-2024 crates). The default build stays on older
toolchains because the feature is off.

The default `axon-runtime` binary wires it up automatically — no custom `main`
needed. Set the URL and a unique node id, and build with the feature:

```bash
AXON_NATS_URL=nats://127.0.0.1:4222 AXON_NODE_ID=node-a \
  cargo run --features nats            # node A (also AXON_PORT, AXON_AUTH_TOKEN…)
```

If `AXON_NATS_URL` is set the runtime joins the cluster on startup; if the
connection fails it logs an error and continues single-node. If the variable is
unset, behaviour is unchanged (single node).

To embed in your own binary instead, wire it explicitly (the
`examples/embed-rust` pattern):

```rust
use axon::registry::registry_cluster;
use axon::transport_nats::NatsTransport;

let (mut router, drivers) = registry_cluster(shards, capacity, metrics.clone());
// spawn/supervise the drivers as usual...

let nats = NatsTransport::connect(&url, node_id, "axon.cluster", router.clone()).await?;
router.set_transport(nats);            // publishes now cross nodes
```

## Verifying two nodes

`infra/docker-compose.yml` already provisions NATS. Bring it up, start two
runtimes on different ports pointing at the same NATS, connect a subscriber to
one and a publisher to the other, and confirm delivery crosses nodes. The script
`scripts/verify-nats.sh` automates this on a ≥1.85 toolchain.

## What is and isn't verified

The cross-node *semantics* — forward → inject → tenant-scoped local fan-out, with
loop prevention and cross-tenant isolation — are covered by the in-memory
two-node tests in `runtime-rust/src/registry.rs`
(`cross_node_publish_delivers_on_the_other_node`,
`cross_node_delivery_respects_tenant_scope`), which run two real `Router`s over
an in-process transport. The `NatsTransport` is the production implementation of
that verified interface; because the pinned sandbox toolchain (Cargo 1.75) can't
compile async-nats, it was not exercised against a live NATS server there. Run
`scripts/verify-nats.sh` in a ≥1.85 environment to close that gap end to end.

## Scope and next steps

This gives cross-node **pub/sub** fan-out (broadcast + local group selection).
Two refinements are natural follow-ups:

- **Cross-node consumer groups.** Today a consumer group load-balances *within* a
  node; a group spanning nodes would have one member selected per node. Mapping
  Axon consumer groups onto NATS **queue subscriptions** would give true
  cluster-wide one-of-group delivery.
- **Durable delivery / replay.** NATS **JetStream** would add persistence so an
  event survives when no subscriber is connected (at-least-once, replay). The
  current transport is core NATS (at-most-once), matching Axon's in-memory model.
