use std::time::Duration;

use spool::init_telemetry;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let telemetry = init_telemetry("spool".to_owned())
        .map_err(|error| -> Box<dyn std::error::Error> { error })?;
    let result = spool::run().await;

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
