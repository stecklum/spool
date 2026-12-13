//! Operational limits shared by enforcement and the console configuration response.
pub(super) const LEASE_DURATION_MS: i64 = 30_000;
pub(super) const HTTP_BATCH_SIZE: usize = 16;
pub(super) const BROKER_REQUESTS_PER_SECOND: u32 = 100;
pub(super) const APPLICATION_REQUESTS_PER_SECOND: u32 = 20;
