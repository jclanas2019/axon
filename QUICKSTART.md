# Axon — Quickstart

Build your own application on Axon in a few minutes. The mental model: **Axon
moves messages; you provide the intelligence.** You write one thing — a worker
with handlers. You *run* the runtime; you don't modify it.

## The three faces

| Face | Path | You… |
|------|------|------|
| Runtime / gateway (Rust) | `runtime-rust/` | **run** it (a binary) |
| Worker SDK (Python) | `workers-python/` (`axon_worker`) | **install** it |
| Templates | `examples/` | **copy** to start your code |

Rule of thumb: *the SDK never ships application handlers — those are yours.* Your
implementation is normally a Python worker.

## 1. Run the runtime

```bash
cd axon
AXON_AUTH_TOKEN=devsecret ./scripts/run-rust.sh
# gateway: ws://127.0.0.1:8080/ws   (also /health, /ready, /metrics)
```

`AXON_AUTH_TOKEN` here is the single-token mode: every connection that presents
it authenticates as one admin identity. Good enough for a first run; see
[multi-tenant](#5-multi-tenant-when-you-need-it) for real separation.

## 2. Create your worker

Copy the template — that directory *is* your project:

```bash
cp -r examples/python-worker my-app
cd my-app
pip install -e ../workers-python        # the SDK
```

Edit `app.py` and put your logic in handlers:

```python
from typing import Any
from axon_worker import AxonEvent, AxonWorker, Settings

worker = AxonWorker.from_settings(Settings.from_env(), name="my-app")

@worker.handler("chat.message.created")          # a specific topic
async def on_chat(event: AxonEvent) -> dict[str, Any]:
    # event.topic / event.source / event.event_id / event.payload
    # your intelligence: call a model, a DB, a tool…
    return {"reply": f"got: {event.payload}"}     # emitted as chat.message.created.processed

@worker.handler("*")                              # optional catch-all
async def observe(event: AxonEvent) -> None:
    return None                                   # returning None emits nothing
```

Two conventions the SDK handles for you: if a handler **returns a dict**, it is
published as `{topic}.processed`; if it **raises or times out**, the message is
sent to `worker.dead_letter` instead of killing the connection (per-message
isolation).

## 3. Run your worker

```bash
cd my-app
AXON_AUTH_TOKEN=devsecret AXON_WS_URL=ws://127.0.0.1:8080/ws \
  axon-worker --app app:worker
```

## 4. Trigger an event

Open `examples/browser-client.html` and connect to
`ws://127.0.0.1:8080/ws?token=devsecret` (browsers can't set headers on a
WebSocket, so the token goes in the query string — the runtime accepts both).
Publish `{ "topic": "chat.message.created", "payload": {"text": "hi"} }` and
watch `chat.message.created.processed` come back.

Full loop: **client publishes → runtime routes → your worker handles → runtime
returns the response.** Everything else is more handlers.

## The message contract

Everything on the wire is an `AxonEvent` (schema: `schemas/axon-event.schema.json`):

```json
{ "event_id": "uuid", "topic": "some.thing", "source": "who", "payload": {} }
```

You design your own topic space. The SDK also exposes OTP-style primitives to
coordinate your own processes: `await worker.monitor(target)` (get a
`session.down` when it exits), `await worker.link(target)` / `unlink(target)`
(abnormal exits propagate).

## 5. Multi-tenant (when you need it)

Swap the single token for a **token directory** to isolate tenants and scope
permissions:

```bash
AXON_AUTH_TOKENS='[
  {"token":"tok-client","id":"alice","tenant":"acme","scopes":["publish","control"]},
  {"token":"tok-worker","id":"my-app","tenant":"svc","scopes":["admin"]}
]' ./scripts/run-rust.sh
```

Scopes: `publish` (emit), `control` (monitor/link), `admin` (crosses tenants). A
normal publish only reaches sessions **in the same tenant** — so a worker that
serves every tenant declares `admin`. Each client presents its own token; your
worker presents its own via `AXON_AUTH_TOKEN=tok-worker`. No authorization code
on your side — the runtime enforces it.

## 6. Scale horizontally (no Kubernetes)

Run several replicas of your worker in a **consumer group** and each event goes
to exactly one of them (shared load, not duplicated work):

```bash
AXON_WORKER_GROUP=chat-workers AXON_AUTH_TOKEN=devsecret \
  axon-worker --app app:worker      # start this N times
```

Or manage replicas + autoscaling in-process with `WorkerPool` and `Autoscaler`.
See **[docs/scaling.md](docs/scaling.md)** for the full "Kubernetes-style
scaling without Kubernetes" guide.

## 7. Alternative: embed the runtime (Rust)

If you need to touch the gateway itself (custom routes/middleware), use it as a
library instead of forking it — template in `examples/embed-rust/`:

```rust
use axon::{bootstrap, build_router, Config};
use axum::{routing::get, Router};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let config = Config::from_env()?;
    let addr = config.socket_addr()?;
    let state = bootstrap(config);                        // supervised registry + state
    let app: Router = build_router(state)                 // /ws, /health, /ready, /metrics
        .route("/version", get(|| async { "my-runtime" }));
    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, app).await?;
    Ok(())
}
```

## Dev loop

`scripts/run-rust.sh` (gateway), `scripts/run-worker.sh` (worker with an
auto-created venv), `scripts/dev-up.sh` / `dev-down.sh`, `scripts/test.sh` (Rust
+ Python suites), `scripts/format.sh`. Day to day you edit `app.py`, restart the
worker (or let `serve_forever` reconnect with backoff after a transient failure),
and fire events.

---

**Honest scope note:** the `infra/` compose file provisions NATS/Redis, but the
runtime does **not** use them yet — Axon is single-node today. You don't need
them for development or a single process. They only matter for scaling *across
machines*, which is not yet built.
