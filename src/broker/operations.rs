use std::{
    path::PathBuf,
    sync::{
        Arc, RwLock,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use opentelemetry::{
    KeyValue,
    metrics::{Meter, ObservableGauge},
};
use serde::Serialize;
use tokio::time::{Instant, MissedTickBehavior, interval};
use tokio_util::sync::CancellationToken;

use super::store::{
    StoreError,
    statistics::{DeliveryStatistics, sample},
};

pub(crate) mod monitoring;

const INTERVAL: Duration = Duration::from_secs(15);
const MAX_AGE: Duration = Duration::from_secs(45);

#[derive(Clone, Default)]
pub(super) struct Statistics(Option<Arc<StatisticsState>>);

#[derive(Default)]
struct StatisticsState {
    latest: RwLock<Option<Arc<Snapshot>>>,
    enabled: AtomicBool,
}

struct Snapshot {
    captured: Instant,
    sampled_at: i64,
    targets: Vec<TargetSnapshot>,
}

#[derive(Serialize)]
struct TargetSnapshot {
    namespace: String,
    target: String,
    #[serde(flatten)]
    statistics: DeliveryStatistics,
}

impl Snapshot {
    fn fresh(&self) -> bool {
        self.captured.elapsed() < MAX_AGE
    }
}

impl Statistics {
    pub(super) fn enabled() -> Self {
        Self(Some(Arc::new(StatisticsState {
            enabled: AtomicBool::new(true),
            ..StatisticsState::default()
        })))
    }

    pub(super) fn set_enabled(&self, enabled: bool) {
        if let Some(state) = &self.0 {
            state.enabled.store(enabled, Ordering::Relaxed);
            if let Ok(mut snapshot) = state.latest.write() {
                *snapshot = None;
            }
        }
    }

    fn is_enabled(&self) -> bool {
        self.0
            .as_ref()
            .is_some_and(|state| state.enabled.load(Ordering::Relaxed))
    }

    fn latest(&self) -> Option<Arc<Snapshot>> {
        self.0.as_ref()?.latest.read().ok()?.clone()
    }

    pub(super) fn response(&self) -> serde_json::Value {
        match self.latest() {
            Some(snapshot) => serde_json::json!({
                "status": if snapshot.fresh() { "fresh" } else { "stale" },
                "sampledAtUnixMs": snapshot.sampled_at,
                "targets": snapshot.targets,
            }),
            None => serde_json::json!({
                "status": if self.is_enabled() { "unavailable" } else { "disabled" },
                "sampledAtUnixMs": null,
                "targets": [],
            }),
        }
    }

    pub(super) fn observe(
        &self,
        meter: &Meter,
    ) -> (
        ObservableGauge<u64>,
        ObservableGauge<u64>,
        [ObservableGauge<f64>; 2],
    ) {
        let state = self.clone();
        let fresh = meter
            .u64_observable_gauge("spool.broker.statistics.fresh")
            .with_callback(move |observer| {
                if state.is_enabled() {
                    observer.observe(
                        u64::from(state.latest().is_some_and(|sample| sample.fresh())),
                        &[],
                    );
                }
            })
            .build();
        let state = self.clone();
        let counts = meter
            .u64_observable_gauge("spool.broker.target.deliveries")
            .with_callback(move |observer| {
                if let Some(snapshot) = state.latest().filter(|sample| sample.fresh()) {
                    for entry in &snapshot.targets {
                        for (state, count) in entry.statistics.counts.by_state() {
                            observer.observe(
                                count,
                                &[
                                    KeyValue::new("namespace", entry.namespace.clone()),
                                    KeyValue::new("target", entry.target.clone()),
                                    KeyValue::new("state", state),
                                ],
                            );
                        }
                    }
                }
            })
            .build();
        let age_gauge = |name, age: fn(&DeliveryStatistics) -> Option<i64>| {
            let state = self.clone();
            meter
                .f64_observable_gauge(name)
                .with_unit("s")
                .with_callback(move |observer| {
                    if let Some(snapshot) = state.latest().filter(|sample| sample.fresh()) {
                        for entry in &snapshot.targets {
                            if let Some(ms) = age(&entry.statistics) {
                                observer.observe(
                                    ms as f64 / 1000.0,
                                    &[
                                        KeyValue::new("namespace", entry.namespace.clone()),
                                        KeyValue::new("target", entry.target.clone()),
                                    ],
                                );
                            }
                        }
                    }
                })
                .build()
        };
        (
            fresh,
            counts,
            [
                age_gauge("spool.broker.target.oldest_pending_age", |stats| {
                    stats.oldest_pending_age_ms
                }),
                age_gauge("spool.broker.target.oldest_ready_age", |stats| {
                    stats.counts.oldest_ready_age_ms
                }),
            ],
        )
    }

    pub(super) async fn run(
        self,
        path: PathBuf,
        targets: Vec<monitoring::Target>,
        shutdown: CancellationToken,
    ) -> Result<(), StoreError> {
        tracing::info!(
            monitoring_targets = targets.len(),
            "Broker statistics sampling started"
        );
        let targets: Arc<[monitoring::Target]> = targets.into();
        self.sample_loop(shutdown, move |shutdown| {
            let path = path.clone();
            let targets = Arc::clone(&targets);
            move || {
                let (sampled, statistics) = sample(&path, &targets, shutdown)?;
                let targets = targets
                    .iter()
                    .zip(statistics)
                    .map(|(scope, statistics)| TargetSnapshot {
                        namespace: scope.namespace.as_str().to_owned(),
                        target: scope.reference(),
                        statistics,
                    })
                    .collect();
                Ok((sampled, targets))
            }
        })
        .await
    }

    async fn sample_loop<F, Work>(
        self,
        shutdown: CancellationToken,
        start: F,
    ) -> Result<(), StoreError>
    where
        F: Fn(CancellationToken) -> Work,
        Work: FnOnce() -> Result<(i64, Vec<TargetSnapshot>), StoreError> + Send + 'static,
    {
        let state = self.0.expect("enabled statistics sampler");
        let mut ticks = interval(INTERVAL);
        ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut failures = 0_u64;
        loop {
            tokio::select! {
                biased;
                _ = shutdown.cancelled() => return Ok(()),
                _ = ticks.tick() => {}
            }
            let captured = Instant::now();
            // The blocking task sees cancellation through SQLite's progress handler. Always join it.
            let sampled = tokio::task::spawn_blocking(start(shutdown.clone()))
                .await
                .map_err(StoreError::Join)?;
            if shutdown.is_cancelled() {
                return Ok(());
            }
            match sampled {
                Ok((sampled_at, targets)) => {
                    *state.latest.write().expect("statistics snapshot lock") =
                        Some(Arc::new(Snapshot {
                            captured,
                            sampled_at,
                            targets,
                        }));
                    if failures > 0 {
                        tracing::info!(
                            failed_samples = failures,
                            "Broker statistics sampling recovered"
                        );
                        failures = 0;
                    }
                }
                Err(error) => {
                    if failures == 0 {
                        let reason = match error {
                            StoreError::NamespaceNotFound
                            | StoreError::TargetNotFound
                            | StoreError::TopicNotFound => "target_unavailable",
                            StoreError::StatisticsInterrupted => "sampling_interrupted",
                            StoreError::Read(error)
                                if error.sqlite_error_code()
                                    == Some(rusqlite::ErrorCode::OperationInterrupted) =>
                            {
                                "sampling_interrupted"
                            }
                            _ => "storage_read_failed",
                        };
                        tracing::warn!(reason, "Broker statistics sampling failed");
                    }
                    failures += 1;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests;
