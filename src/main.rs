use spool::init_telemetry;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let telemetry = init_telemetry().map_err(|error| -> Box<dyn std::error::Error> { error })?;
    let trace_provider = telemetry.trace_provider;
    let meter_provider = telemetry.meter_provider;

    let result = spool::run().await;
    let tracer_shutdown_result =
        tokio::task::spawn_blocking(move || trace_provider.shutdown()).await;
    let meter_shutdown_result =
        tokio::task::spawn_blocking(move || meter_provider.shutdown()).await;

    result?;
    tracer_shutdown_result??;
    meter_shutdown_result??;

    Ok(())
}
