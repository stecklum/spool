use std::{
    sync::{Arc, RwLock},
    time::Duration,
};

use tokio::{
    sync::watch,
    time::{Instant, MissedTickBehavior, interval},
};
use tokio_util::sync::CancellationToken;

use super::{access::Snapshot, store::actor::MessageStoreHandle};

const INTERVAL: Duration = Duration::from_secs(1);
const MAX_AGE: Duration = Duration::from_secs(3);

#[derive(Clone, Default)]
pub(super) struct Health {
    snapshot: Arc<RwLock<HealthSnapshot>>,
    policy: Option<watch::Receiver<Arc<Snapshot>>>,
}

#[derive(Default)]
struct HealthSnapshot {
    last_success: Option<Instant>,
    last_check_succeeded: bool,
}

impl Health {
    pub(super) fn with_policy(policy: watch::Receiver<Arc<Snapshot>>) -> Self {
        Self {
            policy: Some(policy),
            ..Self::default()
        }
    }

    pub(super) fn ready(&self, shutdown: &CancellationToken) -> bool {
        self.not_ready_reason(shutdown).is_none()
    }

    fn not_ready_reason(&self, shutdown: &CancellationToken) -> Option<&'static str> {
        if shutdown.is_cancelled() {
            return Some("shutdown");
        }
        if self
            .policy
            .as_ref()
            .is_some_and(|policy| policy.borrow().revision <= 0)
        {
            return Some("access_policy_unavailable");
        }
        match self.snapshot.read() {
            Ok(snapshot) if snapshot.last_check_succeeded => snapshot
                .last_success
                .is_none_or(|last| last.elapsed() >= MAX_AGE)
                .then_some("storage_probe_stale"),
            _ => Some("storage_probe_unavailable"),
        }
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
        tokio::join!(
            self.probe_storage(store, &shutdown),
            self.log_readiness(&shutdown)
        );
    }

    async fn probe_storage(&self, store: MessageStoreHandle, shutdown: &CancellationToken) {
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
                let mut snapshot = self.snapshot.write().expect("health snapshot lock");
                snapshot.last_check_succeeded = result.is_ok();
                if result.is_ok() {
                    snapshot.last_success = Some(Instant::now());
                }
            }
        }
    }

    async fn log_readiness(&self, shutdown: &CancellationToken) {
        let mut ticks = interval(INTERVAL);
        ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
        // Check the snapshot independently of the probe, which may be waiting on storage.
        let mut was_ready = false;
        loop {
            tokio::select! {
                biased;
                _ = shutdown.cancelled() => return,
                _ = ticks.tick() => {}
            }
            let reason = self.not_ready_reason(shutdown);
            match (was_ready, reason) {
                (false, None) => tracing::info!("Broker is ready"),
                (true, Some(reason)) if reason != "shutdown" => {
                    tracing::warn!(reason, "Broker lost readiness")
                }
                _ => {}
            }
            was_ready = reason.is_none();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn target_health_requires_a_policy_and_fresh_storage() {
        let (policy, receiver) = watch::channel(Arc::new(Snapshot::empty()));
        let health = Health::with_policy(receiver);
        let shutdown = CancellationToken::new();
        assert!(!health.ready(&shutdown));

        *health.snapshot.write().unwrap() = HealthSnapshot {
            last_success: Some(Instant::now()),
            last_check_succeeded: true,
        };
        assert!(!health.ready(&shutdown));
        policy.send_replace(Arc::new(Snapshot::parse(1, "version = 1").unwrap()));
        assert!(health.ready(&shutdown));

        shutdown.cancel();
        assert!(!health.ready(&shutdown));
    }

    #[tokio::test(start_paused = true)]
    async fn logs_readiness_loss_once_while_storage_is_stale() {
        use opentelemetry::logs::AnyValue;
        use opentelemetry_appender_tracing::layer::OpenTelemetryTracingBridge;
        use opentelemetry_sdk::logs::{InMemoryLogExporter, SdkLoggerProvider};
        use tracing::instrument::WithSubscriber;
        use tracing_subscriber::prelude::*;

        let exporter = InMemoryLogExporter::default();
        let provider = SdkLoggerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        let subscriber =
            tracing_subscriber::registry().with(OpenTelemetryTracingBridge::new(&provider));
        let health = Health::default();
        let mark_healthy = || {
            *health.snapshot.write().unwrap() = HealthSnapshot {
                last_success: Some(Instant::now()),
                last_check_succeeded: true,
            };
        };
        mark_healthy();
        let shutdown = CancellationToken::new();
        let reporting = tokio::spawn({
            let health = health.clone();
            let shutdown = shutdown.clone();
            async move { health.log_readiness(&shutdown).await }.with_subscriber(subscriber)
        });
        tokio::task::yield_now().await;
        tokio::time::advance(MAX_AGE).await;
        tokio::task::yield_now().await;
        tokio::time::advance(INTERVAL).await;
        tokio::task::yield_now().await;
        mark_healthy();
        tokio::time::advance(INTERVAL).await;
        tokio::task::yield_now().await;
        shutdown.cancel();
        reporting.await.unwrap();

        let logs = exporter.get_emitted_logs().unwrap();
        let bodies: Vec<_> = logs.iter().map(|log| log.record.body().cloned()).collect();
        let text = |value: &str| Some(AnyValue::String(value.to_owned().into()));
        assert_eq!(
            bodies,
            [
                text("Broker is ready"),
                text("Broker lost readiness"),
                text("Broker is ready")
            ]
        );
        assert!(logs[1].record.attributes_iter().any(|(key, value)| {
            key.as_str() == "reason" && Some(value.clone()) == text("storage_probe_stale")
        }));
        provider.shutdown().unwrap();
    }
}
