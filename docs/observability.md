# Observability — metrics, tracing, and OpenTelemetry

Axon ships three layers of observability. The first two are always on and
verified in this repo; the third (OTLP export) is an optional, feature-gated
integration.

## 1. Metrics (Prometheus + JSON)

The runtime exposes:

- `GET /metrics` — Prometheus text format.
- `GET /metrics.json` — the same counters as JSON (CORS-open, for dashboards).
- `GET /health`, `GET /ready` — liveness/readiness probes.

Counters include connections (total/active), messages (in/out), mailbox drops,
registry restarts, **mesh outlier ejections**, and **dead-lettered messages**.

Scrape `/metrics` from Prometheus, or point an **OpenTelemetry Collector** at it
with the Prometheus receiver — no code changes needed.

## 2. Distributed tracing (W3C Trace Context)

Every publish is assigned a W3C `traceparent` (`00-<trace-id>-<span-id>-01`) at
the gateway and carried on the event (`AxonEvent.trace`). When a worker replies
(`.processed`) or dead-letters a message, the SDK **propagates** the same
traceparent, so a request and all its downstream effects **share one trace-id**.
If an incoming frame already carries a `traceparent`, the gateway **continues**
that trace (same trace-id, fresh span-id per hop) rather than re-rooting it.

This is verified end-to-end: a customer request and its triage `.processed` reply
are observed to share a trace-id (`registry`/example smokes and the trace layer
in `session.rs`). The observability dashboard groups events by trace-id to show
each request's fan-out live.

The runtime also emits a `tracing` span (target `axon::trace`) per publish, which
is what the OTLP exporter below ships upstream.

## 3. OpenTelemetry OTLP export (optional, `--features otel`)

Export the `tracing` spans to an OpenTelemetry collector over OTLP/gRPC:

```
cargo run --features otel
```

Configuration (standard OTel env vars):

- `OTEL_EXPORTER_OTLP_ENDPOINT` — collector endpoint (default `http://127.0.0.1:4317`).
- `OTEL_SERVICE_NAME` — service name (default `axon-runtime`).

Wiring lives in `src/telemetry.rs`: without the feature, `telemetry::init()` sets
up structured JSON logs; with it, it additionally installs a
`tracing-opentelemetry` layer backed by an OTLP span exporter.

### Honest scope

Like the `nats` feature, the OTLP dependency tree needs a modern toolchain
(edition 2024), so the **default build never compiles it** and it is **not
verified in this repo's sandbox**. The OpenTelemetry crates also change their API
frequently; `Cargo.toml` pins a consistent 0.27-line set. If `--features otel`
doesn't compile, bump the four OTel crates together and adjust the handful of
calls in `telemetry.rs` (they're isolated to one function). Layers 1 and 2 above
are fully functional and verified without this feature.

## Try it

With the support-desk example running (`examples/support-desk/run.sh`), open:

```
http://127.0.0.1:8090/observability.html
```

Press "Simulate traffic" and watch throughput, reliability KPIs (from
`/metrics.json`), and a live feed of distributed traces (each request and its
`.processed` reply sharing a trace-id).
