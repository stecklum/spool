#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let provider = spool::init_tracing()
        .await
        .map_err(|error| -> Box<dyn std::error::Error> { error })?;

    let result = spool::run().await;
    let shutdown_result = tokio::task::spawn_blocking(move || provider.shutdown()).await;

    result?;
    shutdown_result??;

    Ok(())
}
