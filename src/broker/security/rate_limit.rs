use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Instant,
};

use tokio::sync::Semaphore;

use super::authorization::{ApplicationIdentity, AuthorizationPolicy};

const TOKEN_UNIT: u128 = 1_000_000_000;

pub(in crate::broker) struct TokenBucket {
    balance: u128,
    capacity: u128,
    rate: u128,
    last_refill: Instant,
}

impl TokenBucket {
    pub(in crate::broker) fn new(rate: u32, burst: u32, now: Instant) -> Self {
        assert!(rate > 0 && burst > 0);
        let capacity = u128::from(burst) * TOKEN_UNIT;
        Self {
            balance: capacity,
            capacity,
            rate: rate.into(),
            last_refill: now,
        }
    }

    pub(in crate::broker) fn try_take(&mut self, now: Instant) -> bool {
        let Some(elapsed) = now.checked_duration_since(self.last_refill) else {
            return false;
        };
        let refill = elapsed.as_nanos().saturating_mul(self.rate);
        self.balance = self.balance.saturating_add(refill).min(self.capacity);
        self.last_refill = now;
        if self.balance < TOKEN_UNIT {
            return false;
        }
        self.balance -= TOKEN_UNIT;
        true
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum RateLimitError {
    Exhausted,
    Unavailable,
}

struct ApplicationLimits {
    requests: Mutex<TokenBucket>,
    consumer_slots: Arc<Semaphore>,
}

pub(crate) struct RateLimits {
    now: fn() -> Instant,
    global: Arc<Mutex<TokenBucket>>,
    applications: HashMap<ApplicationIdentity, Arc<ApplicationLimits>>,
}

impl RateLimits {
    pub(crate) fn new(policy: &AuthorizationPolicy) -> Self {
        Self::with_limits(policy, (100, 200), (20, 40), Instant::now)
    }

    pub(crate) fn with_limits(
        policy: &AuthorizationPolicy,
        global: (u32, u32),
        application: (u32, u32),
        clock: fn() -> Instant,
    ) -> Self {
        let now = clock();
        let applications = policy
            .identities()
            .map(|identity| {
                (
                    identity.clone(),
                    Arc::new(ApplicationLimits {
                        requests: Mutex::new(TokenBucket::new(application.0, application.1, now)),
                        consumer_slots: Arc::new(Semaphore::new(2)),
                    }),
                )
            })
            .collect();
        Self {
            now: clock,
            global: Arc::new(Mutex::new(TokenBucket::new(global.0, global.1, now))),
            applications,
        }
    }

    pub(in crate::broker) fn reconfigured(&self, policy: &AuthorizationPolicy) -> Self {
        let mut next = Self::new(policy);
        next.global = self.global.clone();
        for (identity, limits) in &mut next.applications {
            if let Some(previous) = self.applications.get(identity) {
                *limits = previous.clone();
            }
        }
        next
    }

    pub(crate) fn global(&self) -> Result<(), RateLimitError> {
        try_take(&self.global, self.now)
    }

    pub(crate) fn application(&self, identity: &ApplicationIdentity) -> Result<(), RateLimitError> {
        if let Some(limits) = self.applications.get(identity) {
            try_take(&limits.requests, self.now)?;
        }
        Ok(())
    }

    pub(crate) fn consumer_slots(&self, identity: &ApplicationIdentity) -> Option<&Arc<Semaphore>> {
        self.applications
            .get(identity)
            .map(|limits| &limits.consumer_slots)
    }
}

fn try_take(bucket: &Mutex<TokenBucket>, now: fn() -> Instant) -> Result<(), RateLimitError> {
    let mut bucket = bucket.lock().map_err(|_| RateLimitError::Unavailable)?;
    bucket
        .try_take(now())
        .then_some(())
        .ok_or(RateLimitError::Exhausted)
}

#[cfg(test)]
#[test]
fn token_bucket_enforces_burst_rate_and_fractional_refill() {
    use std::time::Duration;
    let start = Instant::now();
    let mut bucket = TokenBucket::new(20, 2, start);
    for (millis, accepted) in [
        (0, true),
        (0, true),
        (0, false),
        (49, false),
        (50, true),
        (99, false),
        (100, true),
        (10000, true),
        (10000, true),
        (10000, false),
    ] {
        assert_eq!(
            bucket.try_take(start + Duration::from_millis(millis)),
            accepted
        );
    }
    assert!(!bucket.try_take(start));
    let far = start + Duration::from_secs(1_000_000_000);
    assert!(bucket.try_take(far));
    assert!(bucket.try_take(far));
    assert!(!bucket.try_take(far));
}
