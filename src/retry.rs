use std::{num::NonZeroU32, time::Duration};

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

#[cfg(test)]
mod tests {
    use std::{num::NonZeroU32, time::Duration};

    use crate::retry::RetryPolicy;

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
