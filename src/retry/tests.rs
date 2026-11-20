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
