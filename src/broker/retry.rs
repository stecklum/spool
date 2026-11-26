use std::{fmt, num::NonZeroU64, str::FromStr};

pub(crate) const MAX_ATTEMPTS: u64 = 5;
const INITIAL_RETRY_DELAY_MS: i64 = 1_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FailureDecision {
    RetryAt { available_at_unix_ms: i64 },
    DeadLetter { reason: DeadLetterReason },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DeadLetterReason {
    MaxAttemptsExceeded,
    TtlExpired,
}

impl DeadLetterReason {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::MaxAttemptsExceeded => "max_attempts",
            Self::TtlExpired => "ttl_expired",
        }
    }
}

impl FromStr for DeadLetterReason {
    type Err = InvalidDeadLetterReason;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "max_attempts" => Ok(Self::MaxAttemptsExceeded),
            "ttl_expired" => Ok(Self::TtlExpired),
            _ => Err(InvalidDeadLetterReason),
        }
    }
}

#[derive(Debug)]
pub(crate) struct InvalidDeadLetterReason;

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum RetryError {
    NegativeFailureTime,
    DelayOverflow,
    TimestampOverflow,
}

impl fmt::Display for RetryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::NegativeFailureTime => "failure time precedes the Unix epoch",
            Self::DelayOverflow => "retry delay out of range",
            Self::TimestampOverflow => "retry timestamp out of range",
        })
    }
}

impl std::error::Error for RetryError {}

pub(crate) fn after_failure(
    attempt_count: NonZeroU64,
    failed_at_unix_ms: i64,
) -> Result<FailureDecision, RetryError> {
    if failed_at_unix_ms < 0 {
        return Err(RetryError::NegativeFailureTime);
    }
    if attempt_count.get() >= MAX_ATTEMPTS {
        return Ok(FailureDecision::DeadLetter {
            reason: DeadLetterReason::MaxAttemptsExceeded,
        });
    }

    let exponent = u32::try_from(attempt_count.get() - 1).map_err(|_| RetryError::DelayOverflow)?;
    let delay_ms = 1_i64
        .checked_shl(exponent)
        .and_then(|multiplier| INITIAL_RETRY_DELAY_MS.checked_mul(multiplier))
        .ok_or(RetryError::DelayOverflow)?;
    let available_at_unix_ms = failed_at_unix_ms
        .checked_add(delay_ms)
        .ok_or(RetryError::TimestampOverflow)?;
    Ok(FailureDecision::RetryAt {
        available_at_unix_ms,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::broker::message::MessageTtl;

    #[test]
    fn retry_policy_enforces_attempt_limits_and_checked_backoff() {
        for (attempt, available_at_unix_ms) in
            [(1, 101_000), (2, 102_000), (3, 104_000), (4, 108_000)]
        {
            assert_eq!(
                after_failure(NonZeroU64::new(attempt).unwrap(), 100_000),
                Ok(FailureDecision::RetryAt {
                    available_at_unix_ms,
                })
            );
        }
        for attempt in [5, 6, u64::MAX] {
            assert_eq!(
                after_failure(NonZeroU64::new(attempt).unwrap(), 100_000),
                Ok(FailureDecision::DeadLetter {
                    reason: DeadLetterReason::MaxAttemptsExceeded,
                })
            );
        }
        assert_eq!(
            after_failure(NonZeroU64::MIN, i64::MAX - 999),
            Err(RetryError::TimestampOverflow)
        );
        assert_eq!(
            after_failure(NonZeroU64::MIN, -1),
            Err(RetryError::NegativeFailureTime)
        );

        for invalid in [0, 999, 604_800_001] {
            assert!(MessageTtl::try_from(invalid).is_err());
        }
        for valid in [1_000, 604_800_000] {
            assert_eq!(MessageTtl::try_from(valid).unwrap().as_millis(), valid);
        }
    }
}
