pub(crate) mod access;
mod admin;
#[cfg(all(unix, feature = "amqp"))]
mod amqp;
mod api;
mod configuration;
#[cfg(unix)]
mod control;
#[cfg(test)]
mod crash_support;
pub mod delivery;
mod diagnostics;
mod health;
mod limits;
pub mod message;
mod metrics;
pub(crate) mod operations;
pub mod publish;
pub mod resource;
pub(crate) mod retry;
pub(crate) mod runtime;
mod scope;
pub(crate) mod security;
pub mod store;
pub(crate) mod telemetry;
pub(crate) mod webhook;

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}
