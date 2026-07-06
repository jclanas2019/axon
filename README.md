# Axon

A hybrid actor runtime for real-time, AI-native systems: **Rust for the hot
path, Python for the intelligence, messages for boundaries, supervision for
resilience.**

Axon does not run on the BEAM VM, but deliberately borrows OTP's shape on a
Rust + Python stack — per-actor mailboxes, a process registry, supervisors with
restart policies, links/monitors/`trap_exit`, and explicit backpressure.

## Architecture

```text
Clients ── WebSocket ──▶ Rust gateway (Axum + Tokio)
                          ├─ session actors  (own bounded mailbox, keepalive, idle timeout)
                          └─ registry actor  (process registry, routing, links/monitors, supervised)
                                   │  AxonEvent (typed, schema in schemas/)
                          Python workers  (bounded-concurrency dispatch, deadlines, dead-letter, supervised reconnect)
```

See [`docs/architecture.md`](docs/architecture.md) for the actor model and
[`AXON-PRODUCTION-AUDIT.md`](AXON-PRODUCTION-AUDIT.md)-tracked hardening.

## Three faces, cleanly separated

Axon is a **runtime**, an **SDK**, and a set of **templates** — kept apart so you
integrate only what you need:

| Face         | What it is                                   | Where                         |
|--------------|----------------------------------------------|-------------------------------|
| **Runtime**  | Deployable gateway server + infra            | `runtime-rust` (bin), `infra/` |
| **SDK**      | Embeddable Rust lib + installable Python pkg | `runtime-rust` (lib `axon`), `workers-python` (`axon_worker`) |
| **Templates**| Copyable starters, one per integration style | `examples/`                   |

The SDK ships **no** application logic; example handlers and bootstraps live in
`examples/`. See [`examples/README.md`](examples/README.md):

- **Deploy the runtime** as-is → `infra/docker-compose.yml`.
- **Embed the Rust SDK** in your own service → [`examples/embed-rust`](examples/embed-rust).
- **Build a Python worker** → [`examples/python-worker`](examples/python-worker).
- **Connect an end client** (browser/mobile/any language) → [`examples/browser-client.html`](examples/browser-client.html) + the wire contract in `schemas/`.

## Layout

```text
axon/
├── runtime-rust/        # SDK (lib "axon") + reference server bin (axon-runtime)
│   ├── src/             # config, auth, metrics, event, registry, session, supervisor, lib, main
│   └── tests/           # end-to-end integration tests
├── workers-python/      # Python worker SDK (no app logic): axon_worker package
│   └── axon_worker/     # runtime (framework), app (runner), supervisor, settings
├── examples/            # copyable templates: embed-rust, python-worker, browser-client
├── schemas/             # shared AxonEvent contract (JSON Schema)
├── infra/               # Docker Compose (NATS, Redis, runtime, worker)
├── scripts/             # dev/ops shell scripts
└── docs/                # architecture notes
```

## Quick start

```bash
make setup           # env + venv + deps
make run-rust        # gateway on :8080   (or ./scripts/run-rust.sh)
make run-worker      # run the example worker (examples/python-worker)
make docker-up       # or the whole stack via Docker Compose
```

Endpoints: `GET /health` (liveness), `GET /ready` (readiness), `GET /metrics`
(Prometheus), `GET /ws` (WebSocket). With `AXON_AUTH_TOKEN` set, connect with
`Authorization: Bearer <token>` or `ws://.../ws?token=<token>`.

## Development

```bash
make test    # cargo test + pytest
make lint    # cargo fmt/clippy + ruff/mypy
make fmt     # auto-format both stacks
```

Configuration is environment-driven; see [`.env.example`](.env.example). The
message contract lives in [`schemas/axon-event.schema.json`](schemas/axon-event.schema.json)
and is authoritative for both runtimes.

## Status

Production-hardening is tracked in the audit report. Implemented: survivable,
sharded registry, authentication + per-tenant authorization, connection/message limits, keepalive/idle timeout, metrics,
graceful shutdown, worker message isolation with deadlines and dead-letter.
Open: multi-node routing
(NATS), durable state. See the audit for the full list.

## License

MIT — see [LICENSE](LICENSE).

## Author:

Juan Carlos Lanas Ocampo - jc@lab-ai.org

## Integrations

Run LangChain / LangGraph / DeepAgents agents as workers with one call — `register_agent(worker, topic, agent)`. The adapter is structurally typed, so the core SDK pulls in none of them; install an extra (`axon-worker[langgraph]`, `[deepagents]`, `[langchain]`) for the one you use. See [docs/integrations-agents.md](docs/integrations-agents.md).

## Complete example

[`examples/support-desk`](examples/support-desk) is a full multi-tenant app that exercises every layer — runtime, worker SDK, consumer groups, an audit broadcast worker, a client, and run/stop scaffolding. `./run.sh` then `python3 client.py "..."`.
