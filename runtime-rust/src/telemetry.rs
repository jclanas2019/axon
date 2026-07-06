//! Observability wiring for the runtime.
//!
//! **Always on** (no feature needed, and fully verified in this repo):
//! - structured JSON logs via `tracing`,
//! - W3C `traceparent` propagation across the message flow (see `event.rs` and
//!   the publish ingress in `session.rs`, which roots a trace per publish),
//! - Prometheus metrics at `/metrics` and a JSON snapshot at `/metrics.json`.
//!
//! **With `--features otel`**: additionally export tracing spans to an
//! OpenTelemetry collector over OTLP/gRPC. Endpoint comes from
//! `OTEL_EXPORTER_OTLP_ENDPOINT` (default `http://127.0.0.1:4317`); the service
//! name from `OTEL_SERVICE_NAME` (default `axon-runtime`).
//!
//! Like the `nats` feature, the OTLP dependency tree needs a modern toolchain,
//! so the default build never resolves or compiles it. The `otel` code below is
//! version-sensitive (the OpenTelemetry crates change their API often); it
//! targets the 0.27 line pinned in `Cargo.toml`. If it doesn't compile, bump the
//! OTel crates together and adjust these few calls — see `docs/observability.md`.

use tracing_subscriber::EnvFilter;

fn env_filter() -> EnvFilter {
    let directive = std::env::var("RUST_LOG").unwrap_or_else(|_| "info,axum=info".to_string());
    EnvFilter::try_new(directive).unwrap_or_else(|_| EnvFilter::new("info"))
}

/// Initialise logging (and OTLP export when built with `--features otel`).
#[cfg(not(feature = "otel"))]
pub fn init() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(env_filter())
        .json()
        .flatten_event(true)
        .init();
    Ok(())
}

/// Flush and shut down any exporters. No-op without `--features otel`.
#[cfg(not(feature = "otel"))]
pub fn shutdown() {}

#[cfg(feature = "otel")]
pub fn init() -> anyhow::Result<()> {
    use opentelemetry::trace::TracerProvider as _;
    use opentelemetry_otlp::WithExportConfig;
    use opentelemetry_sdk::{trace::SdkTracerProvider, Resource};
    use tracing_subscriber::prelude::*;

    let endpoint = std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT")
        .unwrap_or_else(|_| "http://127.0.0.1:4317".to_string());
    let service = std::env::var("OTEL_SERVICE_NAME").unwrap_or_else(|_| "axon-runtime".to_string());

    let exporter = opentelemetry_otlp::SpanExporter::builder()
        .with_tonic()
        .with_endpoint(endpoint)
        .build()?;

    let provider = SdkTracerProvider::builder()
        .with_batch_exporter(exporter)
        .with_resource(Resource::builder().with_service_name(service).build())
        .build();

    let tracer = provider.tracer("axon");
    let otel_layer = tracing_opentelemetry::layer().with_tracer(tracer);
    let fmt_layer = tracing_subscriber::fmt::layer().json().flatten_event(true);

    tracing_subscriber::registry()
        .with(env_filter())
        .with(fmt_layer)
        .with(otel_layer)
        .try_init()?;

    opentelemetry::global::set_tracer_provider(provider);
    tracing::info!("OpenTelemetry OTLP export enabled");
    Ok(())
}

#[cfg(feature = "otel")]
pub fn shutdown() {
    opentelemetry::global::shutdown_tracer_provider();
}
