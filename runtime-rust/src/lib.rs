//! Axon runtime: a hybrid actor gateway for real-time, AI-native systems.
//!
//! The public surface is [`run`], which builds the HTTP/WebSocket application
//! from a [`Config`] and serves it with graceful shutdown. Everything else is
//! exposed for integration testing and embedding.

pub mod auth;
pub mod config;
pub mod error;
pub mod event;
pub mod mesh;
pub mod metrics;
pub mod principal;
pub mod registry;
pub mod session;
pub mod telemetry;
pub mod supervisor;
pub mod transport;
#[cfg(feature = "nats")]
pub mod transport_nats;

pub use config::{AuthConfig, Config};
pub use error::{Error, Result};
pub use principal::{Principal, Scope};

use std::sync::Arc;

use axum::{
    extract::{ws::WebSocketUpgrade, RawQuery, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use serde::Serialize;
use tokio::sync::Semaphore;
use tower_http::trace::TraceLayer;
use tracing::{error, info};

use crate::metrics::Metrics;
use crate::registry::{registry_cluster, Router as Registry};
use crate::supervisor::supervise;

/// Shared application state handed to every request handler.
#[derive(Clone)]
pub struct AppState {
    pub config: Arc<Config>,
    pub registry: Registry,
    pub metrics: Arc<Metrics>,
    pub connections: Arc<Semaphore>,
}

/// Build the router. Exposed so integration tests can drive it directly.
pub fn build_router(state: AppState) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/ready", get(ready))
        .route("/metrics", get(metrics_endpoint))
        .route("/metrics.json", get(metrics_json_endpoint))
        .route("/ws", get(ws_handler))
        .layer(TraceLayer::new_for_http())
        .with_state(state)
}

/// Construct the shared state and start one supervised registry actor per shard.
pub fn bootstrap(config: Config) -> AppState {
    let config = Arc::new(config);
    let metrics = Arc::new(Metrics::default());
    let (router, drivers) = registry_cluster(
        config.shard_count,
        config.command_bus_capacity,
        metrics.clone(),
    );

    for (index, driver) in drivers.into_iter().enumerate() {
        let policy = config.restart.clone();
        let restart_metrics = metrics.clone();
        tokio::spawn(async move {
            let result = supervise(format!("registry-shard-{index}"), policy, move |generation| {
                if generation > 0 {
                    restart_metrics.registry_restarted();
                }
                driver.clone().run(generation)
            })
            .await;
            if let Err(err) = result {
                error!(shard = index, ?err, "registry shard escalated; terminating process");
                std::process::exit(1);
            }
        });
    }

    AppState {
        connections: Arc::new(Semaphore::new(config.max_connections)),
        config,
        registry: router,
        metrics,
    }
}

/// Serve the runtime until a shutdown signal (SIGINT/SIGTERM) is received.
pub async fn run(config: Config) -> Result<()> {
    let addr = config.socket_addr()?;
    #[allow(unused_mut)]
    let mut state = bootstrap(config);

    #[cfg(feature = "nats")]
    if let Some(url) = state.config.nats_url.clone() {
        let node_id = state.config.node_id.clone();
        match crate::transport_nats::NatsTransport::connect(
            &url,
            node_id.clone(),
            "axon.cluster",
            state.registry.clone(),
        )
        .await
        {
            Ok(transport) => {
                state.registry.set_transport(transport);
                info!(%url, node = %node_id, "NATS cluster transport enabled");
            }
            Err(err) => {
                error!(%url, ?err, "NATS connect failed; continuing single-node");
            }
        }
    }

    let app = build_router(state);

    info!(%addr, "Axon runtime listening");
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .map_err(Error::Bind)?;
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await
        .map_err(Error::Serve)?;
    info!("Axon runtime stopped");
    Ok(())
}

#[derive(Debug, Serialize)]
struct HealthResponse {
    service: &'static str,
    status: &'static str,
}

async fn health() -> Json<HealthResponse> {
    Json(HealthResponse {
        service: "axon-runtime",
        status: "ok",
    })
}

/// Readiness depends on the registry actor answering within a deadline.
async fn ready(State(state): State<AppState>) -> Response {
    match tokio::time::timeout(std::time::Duration::from_secs(2), state.registry.sessions()).await {
        Ok(_) => (StatusCode::OK, "ready").into_response(),
        Err(_) => (StatusCode::SERVICE_UNAVAILABLE, "registry unresponsive").into_response(),
    }
}

async fn metrics_endpoint(State(state): State<AppState>) -> Response {
    (
        [("content-type", "text/plain; version=0.0.4")],
        state.metrics.render_prometheus(),
    )
        .into_response()
}

/// JSON metrics snapshot for the observability dashboard. CORS-open so a
/// dashboard served from another local port can poll it.
async fn metrics_json_endpoint(State(state): State<AppState>) -> Response {
    (
        [("access-control-allow-origin", "*")],
        Json(state.metrics.snapshot()),
    )
        .into_response()
}

async fn ws_handler(
    ws: WebSocketUpgrade,
    State(state): State<AppState>,
    headers: HeaderMap,
    RawQuery(raw_query): RawQuery,
) -> Response {
    // Authenticate before upgrading; resolve the token to a principal.
    let presented = auth::presented_token(&headers, raw_query.as_deref());
    let principal = match state.config.auth.authorize(presented.as_deref()) {
        Some(principal) => principal,
        None => return (StatusCode::UNAUTHORIZED, "unauthorized").into_response(),
    };

    // Enforce the global connection limit.
    let permit = match state.connections.clone().try_acquire_owned() {
        Ok(permit) => permit,
        Err(_) => {
            return (StatusCode::SERVICE_UNAVAILABLE, "connection limit reached").into_response()
        }
    };

    let max = state.config.max_message_bytes;
    ws.max_message_size(max)
        .max_frame_size(max)
        .on_upgrade(move |socket| session::handle_socket(socket, state, permit, principal))
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
    info!("shutdown signal received; draining");
}

/// Self-contained liveness probe: GET /health on the local port. Used by the
/// container `HEALTHCHECK` so it works even in a shell-less (distroless) image.
pub async fn healthcheck() -> anyhow::Result<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let port = std::env::var("AXON_PORT").unwrap_or_else(|_| "8080".to_string());
    let mut stream = tokio::net::TcpStream::connect(format!("127.0.0.1:{port}")).await?;
    stream
        .write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await?;
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await?;
    let head = String::from_utf8_lossy(&buf);
    if head.starts_with("HTTP/1.1 200") {
        Ok(())
    } else {
        anyhow::bail!("healthcheck failed")
    }
}
