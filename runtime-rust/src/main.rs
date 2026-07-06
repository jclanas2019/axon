use axon::{config::Config, run};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    if std::env::args().any(|a| a == "--healthcheck") {
        return axon::healthcheck().await;
    }

    axon::telemetry::init()?;

    let config = Config::from_env()?;
    tracing::info!(?config, "starting Axon runtime");
    let result = run(config).await;
    axon::telemetry::shutdown();
    result?;
    Ok(())
}
