use std::{fmt, num::NonZeroU64, str::FromStr};

pub(crate) use crate::retry_update::PolicyUpdate;
use serde_json::{Value, json};

pub(crate) const ATTEMPT_LIMIT: u8 = 10;
const MAX_DELAY_MS: i64 = 86_400_000;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct RetryPolicy {
    initial_ms: i64,
    tenths: u8,
    maximum_ms: i64,
    attempts: u8,
}

impl PolicyUpdate {
    pub fn policy(&self) -> Result<RetryPolicy, &'static str> {
        let tenths = (self.multiplier * 10.0).round() as u8;
        if f64::from(tenths) / 10.0 != self.multiplier {
            return Err("Use a multiplier from 1 to 10 with at most one decimal place.");
        }
        RetryPolicy::new(
            self.initial_delay_ms,
            tenths,
            self.max_delay_ms,
            self.max_attempts,
        )
    }
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            initial_ms: 1000,
            tenths: 20,
            maximum_ms: 8000,
            attempts: 5,
        }
    }
}

impl RetryPolicy {
    pub fn new(
        initial_ms: i64,
        tenths: u8,
        maximum_ms: i64,
        attempts: u8,
    ) -> Result<Self, &'static str> {
        if !(1000..=MAX_DELAY_MS).contains(&initial_ms)
            || !(initial_ms..=MAX_DELAY_MS).contains(&maximum_ms)
        {
            return Err(
                "Delays must be between 1 second and 24 hours. Maximum delay must cover the initial delay.",
            );
        }
        if !(10..=100).contains(&tenths) {
            return Err("Use a multiplier from 1 to 10.");
        }
        if !(1..=ATTEMPT_LIMIT).contains(&attempts) {
            return Err("Choose between 1 and 10 attempts including the first delivery.");
        }
        Ok(Self {
            initial_ms,
            tenths,
            maximum_ms,
            attempts,
        })
    }

    pub fn max_attempts(self) -> u8 {
        self.attempts
    }

    pub fn values(self) -> (i64, u8, i64, u8) {
        (self.initial_ms, self.tenths, self.maximum_ms, self.attempts)
    }

    pub fn snapshot(self) -> Value {
        json!({
            "initialDelayMs": self.initial_ms,
            "multiplier": f64::from(self.tenths) / 10.0,
            "maxDelayMs": self.maximum_ms,
            "maxAttempts": self.attempts,
        })
    }

    // Round half up once per term. The largest numerator is 86_400_000 * 100^8.
    fn delay_ms(self, attempt: u8) -> i64 {
        debug_assert!((1..self.attempts).contains(&attempt));
        let exponent = u32::from(attempt - 1);
        let divisor = 10_i128.pow(exponent);
        let numerator = i128::from(self.initial_ms) * i128::from(self.tenths).pow(exponent);
        ((numerator + divisor / 2) / divisor).min(i128::from(self.maximum_ms)) as i64
    }

    pub fn schedule(self) -> Vec<i64> {
        (1..self.attempts).map(|n| self.delay_ms(n)).collect()
    }
}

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
    TimestampOverflow,
}

impl fmt::Display for RetryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::NegativeFailureTime => "failure time precedes the Unix epoch",
            Self::TimestampOverflow => "retry timestamp out of range",
        })
    }
}

impl std::error::Error for RetryError {}

impl RetryPolicy {
    pub fn after_failure(
        self,
        attempt_count: NonZeroU64,
        failed_at_unix_ms: i64,
    ) -> Result<FailureDecision, RetryError> {
        if failed_at_unix_ms < 0 {
            return Err(RetryError::NegativeFailureTime);
        }
        if attempt_count.get() >= u64::from(self.max_attempts()) {
            return Ok(FailureDecision::DeadLetter {
                reason: DeadLetterReason::MaxAttemptsExceeded,
            });
        }

        let delay_ms = self.delay_ms(attempt_count.get() as u8);
        let available_at_unix_ms = failed_at_unix_ms
            .checked_add(delay_ms)
            .ok_or(RetryError::TimestampOverflow)?;
        Ok(FailureDecision::RetryAt {
            available_at_unix_ms,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::broker::message::MessageTtl;

    #[test]
    fn schedules_use_exact_powers_with_one_final_rounding() {
        assert_eq!(
            RetryPolicy::new(1001, 15, 5000, 6).unwrap().schedule(),
            [1001, 1502, 2252, 3378, 5000]
        );
        assert_eq!(
            RetryPolicy::new(1000, 10, 1000, 10).unwrap().schedule(),
            [1000; 9]
        );
        assert_eq!(
            RetryPolicy::new(MAX_DELAY_MS, 100, MAX_DELAY_MS, 10)
                .unwrap()
                .schedule(),
            [MAX_DELAY_MS; 9]
        );
        assert!(
            RetryPolicy::new(1000, 10, 1000, 1)
                .unwrap()
                .schedule()
                .is_empty()
        );
        for (start, factor, cap, count) in [
            (999, 10, 1000, 1),
            (1001, 10, 1000, 1),
            (1000, 9, 1000, 2),
            (1000, 101, 1000, 1),
            (1000, 10, MAX_DELAY_MS + 1, 1),
            (1000, 10, 1000, 0),
            (1000, 10, 1000, 11),
        ] {
            assert!(RetryPolicy::new(start, factor, cap, count).is_err());
        }
    }

    #[test]
    fn retry_policy_enforces_attempt_limits_and_checked_backoff() {
        for (attempt, available_at_unix_ms) in
            [(1, 101_000), (2, 102_000), (3, 104_000), (4, 108_000)]
        {
            assert_eq!(
                RetryPolicy::default().after_failure(NonZeroU64::new(attempt).unwrap(), 100_000),
                Ok(FailureDecision::RetryAt {
                    available_at_unix_ms,
                })
            );
        }
        for attempt in [5, 6, u64::MAX] {
            assert_eq!(
                RetryPolicy::default().after_failure(NonZeroU64::new(attempt).unwrap(), 100_000),
                Ok(FailureDecision::DeadLetter {
                    reason: DeadLetterReason::MaxAttemptsExceeded,
                })
            );
        }
        assert_eq!(
            RetryPolicy::default().after_failure(NonZeroU64::MIN, i64::MAX - 999),
            Err(RetryError::TimestampOverflow)
        );
        assert_eq!(
            RetryPolicy::default().after_failure(NonZeroU64::MIN, -1),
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
