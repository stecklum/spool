#[cfg(test)]
mod tests;

use std::{
    num::NonZeroU32,
    time::{Duration, SystemTime, SystemTimeError, UNIX_EPOCH},
};

#[derive(Debug, Clone, Copy)]
pub(crate) struct RetryPolicy {
    max_attempts: NonZeroU32,
    base_delay: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self::new(NonZeroU32::new(3).unwrap(), Duration::from_millis(200))
    }
}

impl RetryPolicy {
    fn new(max_attempts: NonZeroU32, base_delay: Duration) -> Self {
        Self {
            max_attempts,
            base_delay,
        }
    }

    pub(crate) fn delay_after(&self, failed_attempt: u32) -> Option<Duration> {
        if failed_attempt == 0 || failed_attempt >= self.max_attempts.get() {
            return None;
        }

        let multiplier = 2_u32.checked_pow(failed_attempt - 1)?;
        self.base_delay.checked_mul(multiplier)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RetrySchedule {
    pub(crate) next_attempt: u32,
    pub(crate) due_at_unix_ms: u64,
}

pub(crate) fn remaining_delay(due_at_unix_ms: u64, now_unix_ms: u64) -> Duration {
    Duration::from_millis(due_at_unix_ms.saturating_sub(now_unix_ms))
}

#[derive(Debug)]
pub(crate) enum RetryTimeError {
    BeforeUnixEpoch(SystemTimeError),
    TimestampOverflow,
}

impl std::fmt::Display for RetryTimeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::BeforeUnixEpoch(error) => write!(f, "system clock before Unix epoch: {error}"),
            Self::TimestampOverflow => write!(f, "retry timestamp exceeds u64 milliseconds"),
        }
    }
}

impl std::error::Error for RetryTimeError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::BeforeUnixEpoch(error) => Some(error),
            Self::TimestampOverflow => None,
        }
    }
}

pub(crate) fn current_unix_ms() -> Result<u64, RetryTimeError> {
    unix_ms(SystemTime::now())
}

fn unix_ms(now: SystemTime) -> Result<u64, RetryTimeError> {
    let elapsed = now
        .duration_since(UNIX_EPOCH)
        .map_err(RetryTimeError::BeforeUnixEpoch)?;

    u64::try_from(elapsed.as_millis()).map_err(|_| RetryTimeError::TimestampOverflow)
}

pub(crate) fn deadline_unix_ms(now_unix_ms: u64, delay: Duration) -> Result<u64, RetryTimeError> {
    let delay_ms =
        u64::try_from(delay.as_millis()).map_err(|_| RetryTimeError::TimestampOverflow)?;
    now_unix_ms
        .checked_add(delay_ms)
        .ok_or(RetryTimeError::TimestampOverflow)
}
