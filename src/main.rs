use spool::init_telemetry;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let telemetry = init_telemetry("spool".to_owned())
        .map_err(|error| -> Box<dyn std::error::Error> { error })?;
    let trace_provider = telemetry.trace_provider;
    let meter_provider = telemetry.meter_provider;
    let logger_provider = telemetry.logger_provider;

    let result = spool::run().await;

    let shutdown_results = tokio::task::spawn_blocking(move || {
        let trace = trace_provider.shutdown();
        let metrics = meter_provider.shutdown();
        let logs = logger_provider.shutdown();

        (trace, metrics, logs)
    })
    .await?;

    let (trace, metrics, logs) = shutdown_results;

    if let Err(error) = &trace {
        eprintln!("Trace shutdown failed: {error}");
    }

    if let Err(error) = &metrics {
        eprintln!("Metrics shutdown failed: {error}");
    }

    if let Err(error) = &logs {
        eprintln!("Logs shutdown failed: {error}");
    }

    result?;
    trace?;
    metrics?;
    logs?;

    Ok(())
}
