pub mod broker;
mod config;
mod retry_update;
mod telemetry;
#[cfg(test)]
mod test_support;

pub use telemetry::init_telemetry;

pub async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let startup = config::startup::Startup::from_env(false)
        .map_err(|error| -> Box<dyn std::error::Error> { error })?;
    broker::runtime::run_broker(startup.profile, telemetry::installed(startup.export))
        .await
        .map_err(|error| -> Box<dyn std::error::Error> { error })
}

pub async fn run_process() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    run_process_with_defaults(false).await
}

#[doc(hidden)]
pub async fn run_container_process() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    run_process_with_defaults(true).await
}

async fn run_process_with_defaults(
    container: bool,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    use std::time::Duration;

    let startup = config::startup::Startup::from_env(container)?;
    let (telemetry, capture) = telemetry::init_for_config("spool".to_owned(), &startup)?;
    let result = broker::runtime::run_broker(startup.profile, capture).await;
    if result.is_ok() {
        tracing::info!("Broker shutdown completed");
    }

    let shutdown = tokio::task::spawn_blocking(move || {
        let budget = Duration::from_secs(3);
        for (signal, result) in [
            (
                "traces",
                telemetry.trace_provider.shutdown_with_timeout(budget),
            ),
            (
                "metrics",
                telemetry.meter_provider.shutdown_with_timeout(budget),
            ),
            (
                "logs",
                telemetry.logger_provider.shutdown_with_timeout(budget),
            ),
        ] {
            if result.is_err() {
                eprintln!("OpenTelemetry {signal} shutdown did not flush successfully");
            }
        }
    })
    .await;
    if shutdown.is_err() {
        eprintln!("OpenTelemetry shutdown task failed");
    }
    result?;
    Ok(())
}
