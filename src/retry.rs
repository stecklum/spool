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

#[cfg(test)]
mod tests {
    use std::{
        num::NonZeroU32,
        time::{Duration, UNIX_EPOCH},
    };

    use super::{RetryPolicy, RetryTimeError, deadline_unix_ms, remaining_delay, unix_ms};

    #[test]
    fn remaining_delay_handles_past_and_future() {
        assert_eq!(remaining_delay(1_150, 1_000), Duration::from_millis(150));
        assert_eq!(remaining_delay(1_000, 1_000), Duration::ZERO);
        assert_eq!(remaining_delay(900, 1_000), Duration::ZERO);
        assert_eq!(remaining_delay(0, u64::MAX), Duration::ZERO);
        assert_eq!(
            remaining_delay(u64::MAX, 0),
            Duration::from_millis(u64::MAX)
        );
    }

    #[test]
    fn time_calculation_reports_invalid_clock_and_overflow() {
        assert_eq!(unix_ms(UNIX_EPOCH).unwrap(), 0);
        assert!(matches!(
            unix_ms(UNIX_EPOCH - Duration::from_millis(1)),
            Err(RetryTimeError::BeforeUnixEpoch(_))
        ));
        assert_eq!(
            deadline_unix_ms(1_000, Duration::from_millis(200)).unwrap(),
            1_200
        );
        assert_eq!(
            deadline_unix_ms(u64::MAX, Duration::ZERO).unwrap(),
            u64::MAX
        );
        assert!(matches!(
            deadline_unix_ms(u64::MAX, Duration::from_millis(1)),
            Err(RetryTimeError::TimestampOverflow)
        ));
        assert!(matches!(
            deadline_unix_ms(0, Duration::MAX),
            Err(RetryTimeError::TimestampOverflow)
        ));
    }

    #[test]
    fn retry_policy_with_one_attempt_never_schedules_retry() {
        let policy = RetryPolicy::new(NonZeroU32::new(1).unwrap(), Duration::from_millis(200));

        assert_eq!(policy.delay_after(0), None);
        assert_eq!(policy.delay_after(1), None);
        assert_eq!(policy.delay_after(2), None);
    }

    #[test]
    fn retry_policy_stops_when_delay_duration_would_overflow() {
        let policy = RetryPolicy::new(NonZeroU32::new(3).unwrap(), Duration::MAX);

        assert_eq!(policy.delay_after(1), Some(Duration::MAX));
        assert_eq!(policy.delay_after(2), None);
    }

    #[test]
    fn retry_policy_calculates_backoff() {
        let mut policy = RetryPolicy::default();

        assert_eq!(policy.delay_after(1), Some(Duration::from_millis(200)));
        assert_eq!(policy.delay_after(2), Some(Duration::from_millis(400)));
        assert_eq!(policy.delay_after(3), None);
        assert_eq!(policy.delay_after(0), None);

        policy = RetryPolicy::new(NonZeroU32::new(2).unwrap(), Duration::from_millis(200));

        assert_eq!(policy.delay_after(1), Some(Duration::from_millis(200)));
        assert_eq!(policy.delay_after(2), None);
        assert_eq!(policy.delay_after(3), None);
        assert_eq!(policy.delay_after(0), None);

        policy = RetryPolicy::new(NonZeroU32::new(34).unwrap(), Duration::from_millis(200));

        assert_eq!(policy.delay_after(33), None);
    }
}
