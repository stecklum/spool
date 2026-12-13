//! HTTP adapter for the broker console. Each feature owns its routes and request types.

mod audit;
mod authorization;
mod deliveries;
mod error;
mod keys;
mod local;
mod login;
mod messages;
mod redrive;
mod resources;
mod retention;
mod retry;
mod roles;
mod router;
mod session;
mod settings;
mod signals;
mod state;

#[cfg(test)]
mod tests;

use error::AdminError;
pub(super) use session::Settings as AdminSettings;
pub(super) use state::{Console, Deployment};
