use std::{
    sync::{Arc, RwLock},
    time::Duration,
};

use tokio::time::{Instant, MissedTickBehavior, interval};
use tokio_util::sync::CancellationToken;

use super::store::actor::MessageStoreHandle;

const INTERVAL: Duration = Duration::from_secs(1);
const MAX_AGE: Duration = Duration::from_secs(3);

#[derive(Clone, Default)]
pub(super) struct Health(Arc<RwLock<HealthSnapshot>>);

#[derive(Default)]
struct HealthSnapshot {
    last_success: Option<Instant>,
    last_check_succeeded: bool,
}

impl Health {
    pub(super) fn ready(&self, shutdown: &CancellationToken) -> bool {
        !shutdown.is_cancelled()
            && self.0.read().is_ok_and(|snapshot| {
                snapshot.last_check_succeeded
                    && snapshot
                        .last_success
                        .is_some_and(|last| last.elapsed() < MAX_AGE)
            })
    }

    pub(super) fn observe(
        &self,
        meter: &opentelemetry::metrics::Meter,
        shutdown: CancellationToken,
    ) -> opentelemetry::metrics::ObservableGauge<u64> {
        let health = self.clone();
        meter
            .u64_observable_gauge("spool.broker.ready")
            .with_callback(move |observer| {
                observer.observe(u64::from(health.ready(&shutdown)), &[]);
            })
            .build()
    }

    pub(super) async fn monitor(self, store: MessageStoreHandle, shutdown: CancellationToken) {
        let mut ticks = interval(INTERVAL);
        ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            let result = tokio::select! {
                biased;
                _ = shutdown.cancelled() => return,
                _ = ticks.tick() => tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => return,
                    result = store.check_health() => result,
                },
            };
            if let Some(result) = result {
                let mut snapshot = self.0.write().expect("health snapshot lock");
                snapshot.last_check_succeeded = result.is_ok();
                if result.is_ok() {
                    snapshot.last_success = Some(Instant::now());
                }
            }
        }
    }
}
