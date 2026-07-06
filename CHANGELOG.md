# Changelog

All notable changes to this project are documented here. The format is based on
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and this project adheres
to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- **Observability / OpenTelemetry**: enriched metrics at `/metrics` and
  `/metrics.json`; W3C `traceparent` distributed tracing propagated across the
  message flow (request and its `.processed`/dead-letter replies share a
  trace-id; incoming traces are continued, not re-rooted); optional OTLP span
  export behind `--features otel`; and an observability dashboard
  (`examples/support-desk/observability.html`). See `docs/observability.md`.
- **Service mesh (Envoy/Istio-homologous)**: a traffic-policy layer on message
  delivery — weighted subset routing (canary/blue-green) via `AXON_WORKER_SUBSET`
  and the admin `sys.mesh_route` frame, plus outlier detection/circuit breaking
  and retries with a budget. Engine in `runtime-rust/src/mesh.rs`; see
  `docs/service-mesh.md`.
- **Worker presence + dead-letter visibility**: the SDK now emits
  `worker.heartbeat` (interval via `AXON_HEARTBEAT_SECS`); the support-desk
  dashboard shows live worker presence and a dead-letter panel of handler
  failures.
- **Complete example** `examples/support-desk`: a multi-tenant support-triage
  app wiring the runtime, worker SDK, a consumer-group worker pool, an audit
  broadcast worker, a **live web dashboard**, a client, and run/stop scaffolding
  — verified end-to-end.
- **websockets 14/15 compatibility**: the worker SDK now detects the connect
  header argument (extra_headers vs additional_headers) by version and relaxes
  the pin to `>=12,<16`; `scripts/verify-nats.sh` handles both too.
- **Multi-node clustering (NATS)**: a `ClusterTransport` seam distributes
  delivery across runtime instances — publish forwards to the cluster, remote
  events are injected into local tenant-scoped fan-out, with structural loop
  prevention. Default `LocalTransport` keeps single-node behaviour; production
  `NatsTransport` behind `--features nats` (Cargo >= 1.85). Cross-node semantics
  verified by in-memory two-node tests. The default binary auto-wires NATS
  when `AXON_NATS_URL` is set. See `docs/nats-clustering.md`.
- **Agent integrations**: `axon_worker.integrations.agents` adapts any
  LangChain / LangGraph / DeepAgents `Runnable` into a worker handler via one
  `register_agent(worker, topic, agent)` call — structurally typed, so the core
  SDK stays dependency-free. Optional extras `[langchain]`, `[langgraph]`,
  `[deepagents]`. See `docs/integrations-agents.md` and `examples/agent-worker`.
- **Kubernetes-style scaling (no Kubernetes)**: consumer groups (queue groups)
  in the runtime — grouped replicas share load (one member per event) with
  round-robin + full-mailbox failover, via a `sys.join_group` control frame and
  `AXON_WORKER_GROUP`. New `WorkerPool` (self-healing replicas) and `Autoscaler`
  (HPA-style `ceil(load/target)`) in the Python SDK. See `docs/scaling.md`.
- **Parallel fan-out**: `publish` delivery moved off the per-shard registry
  actor onto the publisher's task, backed by a shared read-optimised subscriber
  directory (RwLock snapshot). Broadcasts now scale across cores instead of
  serialising through one actor per shard. Added `examples/bench_fanout.rs`.
- **Sharded registry**: sessions are partitioned by tenant across `AXON_SHARD_COUNT`
  shards, each an independently-supervised actor, removing the single registry
  as a throughput bottleneck and blast-radius. Session ids encode their shard
  (`"{shard}~{uuid}"`) for O(1) routing; cross-shard monitors/links are resolved
  by routed delivery and a `PeerExit` hand-off.
- Per-principal **authorization**: each connection carries a principal
  (id/tenant/scopes) via `AXON_AUTH_TOKENS`; `publish` fan-out is tenant-scoped
  and the `sys.*` control plane requires the `control` scope and a same-tenant
  target (`admin` crosses tenants). Denials return `sys.denied`.
- Separated the three faces: SDK (`axon` crate, `axon_worker` package) now
  ships no application logic; runnable templates moved to `examples/`
  (`embed-rust`, `python-worker`, `browser-client`). Worker runner loads a
  developer worker via an import string (`--app module:attr` / `AXON_WORKER_APP`),
  and `AxonWorker.from_settings(...)` builds one from the environment.
- Typed, validated runtime configuration (`AXON_*` env vars) with a `Config` type.
- Bearer-token authentication on the WebSocket upgrade (header or `?token=`).
- Global connection limit, max message/frame size, keepalive pings and idle timeout.
- Prometheus `/metrics` endpoint and `/health` (liveness) + `/ready` (readiness).
- Graceful shutdown on SIGINT/SIGTERM; structured JSON logs.
- Registry state now survives supervisor restarts (no full outage on restart).
- OTP-style links, monitors and `trap_exit`; supervised registry.
- Python worker: bounded-concurrency dispatch with per-message deadlines and a
  dead-letter topic; supervised reconnect; installable package with typed settings.
- Integration tests (Rust) and unit tests (Rust + Python); CI, linting and typing.
- `--healthcheck` mode for container health probes.

### Fixed
- Feedback loop caused by topic rewriting and self-echo.
- Full `AxonEvent` envelopes are no longer double-wrapped on ingress.
