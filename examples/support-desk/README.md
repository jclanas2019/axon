# Support desk — a complete Axon example

A small but complete multi-tenant application on Axon that exercises every layer:
the **runtime** (gateway), the **worker SDK** (handlers, consumer groups,
dead-letter), a **client**, and **scaffolding** to run it all.

Customers send support messages; a pool of triage workers — a consumer group —
classifies each one and suggests a reply, sharing the load so each message is
handled by exactly one worker. An ungrouped audit worker sees everything.

```
 customer (tenant: acme)                       ┌── triage-1 ┐
   │  publish support.message.created          │            │  consumer group
   ▼                                           ├── triage-2 ┤  "triage": one
 ┌──────────────── Axon runtime ─────────────┐ │            │  member handles
 │  auth (tenant scope) · session · registry │─┤── triage-3 ┘  each message
 └───────────────────────────────────────────┘ │
   ▲  support.message.created.processed         └── audit (ungrouped: sees all)
   │  (back to the customer)
 customer receives the triage result
```

## Run it

`run.sh` builds the runtime, installs the worker SDK if needed, and starts the
runtime, 3 triage workers (a group), 1 audit worker, and a live dashboard:

```
./run.sh
```

Then open the **live dashboard** and press “Simulate traffic”:

```
http://127.0.0.1:8090/dashboard.html
```

Everything is visible in one view, updating in real time: tickets streaming in,
each triaged by exactly one worker (watch the **worker-load bars balance** across
`triage-1/2/3`), a per-category and per-priority breakdown, and a per-tenant
tally (Acme vs Globex). The dashboard connects as an admin observer — like the
audit worker, it sees every event. You can also type a message and send it as a
chosen tenant.

Prefer the terminal? Send one from the CLI (comment-free, zsh-safe):

```
CUSTOMER_TOKEN=cust-acme python3 client.py "I was charged twice this month"
```

Stop everything:

```
./stop.sh
```

> Note (zsh/macOS): don't paste lines with trailing `# comments` — interactive
> zsh doesn't treat `#` as a comment. The blocks above are comment-free.

## What each piece shows

- `dashboard.html` — a live web dashboard (vanilla HTML+JS, no deps). Connects
  as an admin observer via a query-param token (browsers can't set WS headers),
  renders tickets, per-worker load bars, and category/priority/tenant tallies,
  and can self-drive traffic from two tenants. Shows **live worker presence**
  (green/red dots from `worker.heartbeat`) and a **dead-letter panel** of handler
  failures (press "Send failing" to trigger one). This is the one-view
  "everything at once".
- `triage.py` — the worker doing the work. Registers a handler for
  `support.message.created`, returns a dict that Axon emits as
  `support.message.created.processed`. Joins the `triage` group
  (`AXON_WORKER_GROUP`) so replicas share load. The classifier is deterministic
  so the demo runs offline; a commented block shows where a real LLM/LangGraph
  agent plugs in (`axon-worker[langgraph]`).
- `audit.py` — an **ungrouped** worker with a `"*"` catch-all: it receives a copy
  of every event, unlike the load-balanced group. This is broadcast and group
  delivery coexisting.
- `client.py` — a customer: connects with a tenant-scoped token, publishes, and
  waits for the `.processed` reply. Works with old and new `websockets`.
- `pool_runner.py` — an alternative to launching N processes: runs the triage
  replicas in one process with `WorkerPool` (self-healing) and an `Autoscaler`
  (HPA-style). Run with
  `AXON_AUTH_TOKEN=triage-tok AXON_WORKER_GROUP=triage python3 pool_runner.py`.
- `run.sh` / `stop.sh` / `.env.example` — scaffolding: tokens, ports, wiring.

## Things to try

- **Load balancing:** send 10 messages and watch `handled_by` spread across the
  three replicas.
- **Broadcast vs group:** `tail audit.log` — the auditor sees every request *and*
  reply, while each request is triaged by only one worker.
- **Fault isolation / dead-letter:** send an empty message
  (`python3 -c "import client"` won't; instead publish `{"text": ""}`) — the
  handler raises, the message is dead-lettered to `worker.dead_letter` (visible
  in `audit.log`), and the connection keeps working.
- **Multi-tenant isolation:** add a second customer token in another tenant in
  `run.sh`; its messages never reach the first tenant's customers (only the
  admin workers, which serve everyone).
- **Multi-node:** point two runtimes at NATS (`docs/nats-clustering.md`) and the
  same demo works across nodes.
