pub mod broker;
mod config;
mod retry_update;
mod telemetry;
#[cfg(test)]
mod test_support;

pub use telemetry::init_telemetry;

pub async fn run() -> Result<(), Box<dyn std::error::Error>> {
    broker::runtime::run_broker(broker::access::AccessConfig::from_env()?)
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

    let auth = broker::access::AccessConfig::from_env()?;
    let explicit = [
        "SPOOL_API_TOKEN",
        "SPOOL_API_TOKEN_FILE",
        "SPOOL_OAUTH2_CONFIG",
        "SPOOL_AUTHORIZATION_CONFIG",
        "SPOOL_ADMIN_ENABLED",
        "SPOOL_ADMIN_OIDC_ISSUER",
        "SPOOL_ADMIN_OIDC_CLIENT_ID",
        "SPOOL_ADMIN_OIDC_SECRET_FILE",
        "SPOOL_ADMIN_RECOVERY_ORIGIN",
        "SPOOL_ADMIN_RECOVERY_BIND",
    ]
    .into_iter()
    .any(|name| std::env::var_os(name).is_some());
    let local_defaults = container && auth.is_none() && !explicit;
    let telemetry = telemetry::init_for_config("spool".to_owned(), auth.as_ref(), local_defaults)?;
    let result = if local_defaults {
        broker::runtime::run_local_default().await
    } else {
        broker::runtime::run_broker(auth).await
    };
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
