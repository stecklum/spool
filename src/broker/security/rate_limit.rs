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
        self.try_take_count(now, 1)
    }

    pub(in crate::broker) fn try_take_count(&mut self, now: Instant, count: u32) -> bool {
        let Some(elapsed) = now.checked_duration_since(self.last_refill) else {
            return false;
        };
        let refill = elapsed.as_nanos().saturating_mul(self.rate);
        self.balance = self.balance.saturating_add(refill).min(self.capacity);
        self.last_refill = now;
        let cost = u128::from(count) * TOKEN_UNIT;
        if self.balance < cost {
            return false;
        }
        self.balance -= cost;
        true
    }

    #[cfg(all(unix, feature = "amqp"))]
    pub(in crate::broker) fn refund(&mut self, count: u32) {
        self.balance = (self.balance + u128::from(count) * TOKEN_UNIT).min(self.capacity);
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
        use crate::broker::limits::{APPLICATION_REQUESTS_PER_SECOND, BROKER_REQUESTS_PER_SECOND};
        Self::with_limits(
            policy,
            (BROKER_REQUESTS_PER_SECOND, 200),
            (APPLICATION_REQUESTS_PER_SECOND, 40),
            Instant::now,
        )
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

    #[cfg(all(unix, feature = "amqp"))]
    pub(in crate::broker) fn reserve_requests(
        &self,
        identity: &ApplicationIdentity,
        count: u32,
    ) -> bool {
        let Ok(mut global) = self.global.lock() else {
            return false;
        };
        let Some(application) = self.applications.get(identity) else {
            return false;
        };
        let Ok(mut application) = application.requests.lock() else {
            return false;
        };
        let now = (self.now)();
        if !global.try_take_count(now, count) {
            return false;
        }
        if !application.try_take_count(now, count) {
            global.refund(count);
            return false;
        }
        true
    }

    #[cfg(all(unix, feature = "amqp"))]
    pub(in crate::broker) fn refund_requests(&self, identity: &ApplicationIdentity, count: u32) {
        if let Ok(mut global) = self.global.lock() {
            global.refund(count);
        }
        if let Some(application) = self.applications.get(identity)
            && let Ok(mut requests) = application.requests.lock()
        {
            requests.refund(count);
        }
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

#[cfg(all(test, unix, feature = "amqp"))]
#[test]
fn reserve_receive_and_settlement_budget_together() {
    use std::sync::OnceLock;

    fn now() -> Instant {
        static NOW: OnceLock<Instant> = OnceLock::new();
        *NOW.get_or_init(Instant::now)
    }

    let policy = AuthorizationPolicy::parse(
        br#"
        [[applications]]
        namespace = "demo"
        application = "consumer"
        consume = ["queue:jobs"]
        "#,
    )
    .unwrap();
    let consumer = policy.identities().next().unwrap();
    let limits = RateLimits::with_limits(&policy, (25, 3), (20, 2), now);

    assert!(limits.reserve_requests(consumer, 2));
    assert!(!limits.reserve_requests(consumer, 1));
    // The failed application reservation left the global token available.
    assert_eq!(limits.global(), Ok(()));
    assert!(!limits.reserve_requests(consumer, 1));
    // An empty receive returns its unused settlement reservation.
    limits.refund_requests(consumer, 1);
    assert!(limits.reserve_requests(consumer, 1));
    assert_eq!(limits.global(), Err(RateLimitError::Exhausted));
}
