# Axon Architecture

Axon separates the hot path from the intelligence path, and organises the
runtime as supervised actors that communicate only through messages.

```text
Clients
  ↓
Rust Edge Runtime (Axum + Tokio)
  ↓
Session actors  ── each with its own bounded mailbox
  ↓
Registry actor  ── process registry + routing (supervised)
  ↓
Message boundary (AxonEvent, see schemas/)
  ↓
Python workers  ── supervised connection, reconnect with backoff
  ↓
Message boundary
  ↓
Registry fan-out / directed routing
```

## Design principles

1. Rust owns the hot path: networking, WebSockets, parsing, validation,
   CPU-bound work and concurrency control.
2. Python owns the flexible path: ML, data science, business rules,
   notebooks, automation and experimentation.
3. Boundaries are message-based, typed and observable (`AxonEvent`).
4. Failures are isolated and restartable via supervisors.
5. Backpressure is explicit.

## Actor model

Axon does not run on the Erlang/BEAM VM, but deliberately borrows OTP's shape:

- **Per-actor mailboxes.** Every WebSocket session owns a bounded `mpsc`
  mailbox instead of sharing a global broadcast channel. A message is
  delivered to specific mailboxes, not shouted at everyone.
- **Process registry.** A single `registry` actor tracks `session_id ->
  mailbox` and performs fan-out (`Publish`) or directed sends (`RouteTo`).
  Callers reach it through a handle that resolves the *current* incarnation
  via a `watch` channel — the analogue of an OTP registered name surviving a
  restart.
- **Supervision.** `supervisor::supervise` runs a child with a restart
  intensity limit (`max_restarts` within a window) and exponential backoff +
  jitter. Exceeding the limit escalates the failure. The registry is
  supervised; sessions are transient (a dropped socket deregisters rather
  than restarts). The Python worker supervises its own connection, so a
  transient network drop reconnects with backoff while a persistently
  flapping connection escalates.
- **Explicit backpressure.** Fan-out uses `try_send` on bounded mailboxes: a
  slow consumer causes drops with a warning rather than unbounded buffering
  that would stall the whole registry.

### Links and monitors

Axon implements OTP's two failure-propagation primitives in the registry:

- **Monitor** (`sys.monitor`) is unidirectional and non-invasive: the watcher
  receives a `session.down` event `{ ref, session_id, reason }` when the target
  exits (for *any* reason). Monitoring an absent session fires `DOWN` with
  reason `noproc` immediately.
- **Link** (`sys.link`) is bidirectional. An *abnormal* exit of one end
  propagates to the other, cascading transitively through the link graph.
  A *normal* exit does not disturb linked peers.
- **Trap exit** (`sys.trap_exit`) makes a session receive a linked exit as a
  `session.exit` message `{ from, reason }` instead of dying — the analogue of
  `process_flag(trap_exit, true)`. This is how a supervisor stays alive to
  restart its children.

On connect, each session is told its own id via a `session.welcome` event, so
it can be linked or monitored (the analogue of `self()`). The Python worker
exposes these as `worker.monitor()`, `worker.link()`, `worker.trap_exit()`, etc.

### No feedback loop

The registry excludes the source session when publishing, and the session
layer preserves the client-supplied `topic` instead of rewriting every frame
to `ws.message.received`. Together these remove the reprocessing loop the
earlier scaffold had.

## Roadmap

- Replace in-memory routing with NATS/JetStream or Kafka adapters (the compose
  file already provisions NATS and Redis for this).
- Add typed code generation from the JSON schema.
- Add per-topic worker pools with deadlines and dead-letter queues.
- Promote sessions to a full supervised actor tree using the links/monitors
  already in place.
- Add OpenTelemetry traces across Rust and Python.

## Hardening notes (P0 fixes)

- **Survivable registry.** Registry state (sessions, links, monitors and their
  mailboxes) lives in a shared owner across supervisor restarts, so a registry
  crash rebuilds only the command channel — connected sessions survive.
- **Isolated worker dispatch.** The Python worker runs each message on a bounded
  concurrency pool with a per-message deadline; failures and timeouts are
  dead-lettered to `worker.dead_letter` instead of taking down the connection.
- **Envelope-aware ingress.** A frame that is already a full `AxonEvent`
  envelope is not re-wrapped; bare `{topic, ...}` frames still work.

## Authorization model (P0-2)

Each connection carries a **principal** `{id, tenant, scopes}` resolved from its
token at upgrade. Enforcement happens where a session can affect others:
`publish` fan-out is scoped to the sender's tenant (admins cross tenants), and
the `sys.*` control plane requires the `control` scope plus a same-tenant target.
Denied operations return `sys.denied`. Principals are configured via
`AXON_AUTH_TOKENS`.

## Sharded registry (P0-3)

The registry is partitioned into `AXON_SHARD_COUNT` shards. Sessions are assigned
to a shard by a stable hash of their **tenant**, so same-tenant traffic (the
common, authorized case for publish/monitor/link) stays within one shard, while
different tenants run in parallel and a wedged shard only affects its own
tenants. Each shard is an independent, individually-supervised actor with its own
survivable state (P0-1 applies per shard).

A session id encodes its owning shard as a prefix (`"{shard}~{uuid}"`), so any
holder of an id routes to it in O(1) without a global directory — the way a BEAM
pid encodes its node. Fan-out `publish` broadcasts to every shard (each applies
tenant scoping). Cross-shard monitors and links (e.g. an `admin` worker watching
another tenant) are resolved by routed delivery of the `DOWN`/`EXIT` event and a
`PeerExit` hand-off that continues the exit cascade on the peer's shard.

*Residual:* a single hot tenant still serializes on one shard (no intra-tenant
parallelism yet); `unlink`/`demonitor` broadcast to all shards; and a session
that dies while watching a target on another shard leaves a stale monitor entry
there until that target exits (the fire is then a harmless no-op).

## Delivery fast-path: parallel fan-out (performance)

Publish fan-out does not go through the registry actor. Each shard actor keeps a
shared subscriber directory (a read-optimised table, the analogue of a Phoenix
ETS table); a `publish` runs on the *publishing session's own task*, taking a
brief read lock only to snapshot the matching sender handles (same-tenant peers
plus admins), then releases it and sends lock-free. Because many session tasks
run on the multi-threaded Tokio runtime, many broadcasts proceed in parallel
across cores, rather than serialising through a single registry task per shard.
Writes to the directory (connect/disconnect) take a short write lock and are
rare relative to reads.

*Note:* this parallelism is a multi-core property. On a single core, publisher
tasks interleave and throughput is flat; the scaling shows on multi-core hosts.
A `cargo run --release --example bench_fanout` measures deliveries/second as the
publisher count grows.
