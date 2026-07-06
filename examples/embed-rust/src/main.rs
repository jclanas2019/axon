//! Template: embed the Axon runtime as a library and extend it with your own
//! routes/middleware, instead of running the stock `axon-runtime` binary.

use axon::{bootstrap, build_router, Config};
use axum::{routing::get, Router};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let config = Config::from_env()?;
    let addr = config.socket_addr()?;

    // `bootstrap` spins up the supervised registry and returns shared state;
    // `build_router` gives you Axon's routes (/ws, /health, /ready, /metrics).
    let state = bootstrap(config);
    let app: Router = build_router(state).route("/version", get(|| async { "embed-axon 0.1.0" }));

    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}
