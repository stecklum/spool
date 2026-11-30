pub mod broker;
mod config;
mod telemetry;
#[cfg(test)]
mod test_support;

pub use telemetry::init_telemetry;

pub async fn run() -> Result<(), Box<dyn std::error::Error>> {
    broker::runtime::run_broker()
        .await
        .map_err(|error| -> Box<dyn std::error::Error> { error })
}
