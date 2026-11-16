use std::fmt::Display;

use opentelemetry::{
    KeyValue,
    metrics::{Counter, Histogram, Meter, ObservableGauge},
};
use tokio::sync::mpsc;

use crate::delivery::DeliveryError;

pub(crate) enum Outcome {
    Delivered,
    Failed,
}

impl Display for Outcome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Outcome::Delivered => write!(f, "delivered"),
            Outcome::Failed => write!(f, "failed"),
        }
    }
}

pub(crate) enum ErrorClass {
    Timeout,
    Unavailable,
    Rejected,
}

impl ErrorClass {
    pub(crate) fn from_error(error: &DeliveryError) -> Self {
        match error {
            DeliveryError::TimedOut { .. } => Self::Timeout,
            DeliveryError::Rejected { .. } => Self::Rejected,
            DeliveryError::Unavailable { .. } => Self::Unavailable,
        }
    }
}

impl Display for ErrorClass {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ErrorClass::Timeout => write!(f, "timeout"),
            ErrorClass::Unavailable => write!(f, "unavailable"),
            ErrorClass::Rejected => write!(f, "rejected"),
        }
    }
}

pub(crate) struct SpoolMetrics {
    accepted: Counter<u64>,
    finalized: Counter<u64>,
    attempts: Counter<u64>,
    retries_scheduled: Counter<u64>,
    attempt_duration: Histogram<f64>,
}

impl SpoolMetrics {
    pub(crate) fn new(meter: &Meter) -> Self {
        let accepted = meter
            .u64_counter("spool.events.accepted")
            .with_description("Number of newly accepted events")
            .with_unit("{event}")
            .build();

        let finalized = meter
            .u64_counter("spool.events.finalized")
            .with_description("Number of processed events")
            .with_unit("{event}")
            .build();

        let attempts = meter
            .u64_counter("spool.delivery.attempts")
            .with_description("Number of attempted deliveries")
            .build();

        let retries_scheduled = meter
            .u64_counter("spool.delivery.retries_scheduled")
            .with_description("Number of scheduled retries")
            .build();

        let attempt_duration = meter
            .f64_histogram("spool.delivery.attempt.duration")
            .with_description("Duration of delivery attempts")
            .with_unit("s")
            .with_boundaries(vec![
                0.005, 0.010, 0.025, 0.050, 0.100, 0.200, 0.350, 0.500, 1.000,
            ])
            .build();

        Self {
            accepted,
            finalized,
            attempts,
            retries_scheduled,
            attempt_duration,
        }
    }

    pub(crate) fn record_accepted(&self) {
        self.accepted.add(1, &[]);
    }

    pub(crate) fn record_finalized(&self, outcome: Outcome, error_class: Option<ErrorClass>) {
        let mut attributes = Vec::new();

        attributes.push(KeyValue::new("outcome", outcome.to_string()));

        if let Some(error_class) = error_class {
            attributes.push(KeyValue::new("error_class", error_class.to_string()));
        }

        self.finalized.add(1, &attributes);
    }

    pub(crate) fn record_attempt(&self) {
        self.attempts.add(1, &[]);
    }

    pub(crate) fn record_retry(&self) {
        self.retries_scheduled.add(1, &[]);
    }

    pub(crate) fn record_attempt_duration(
        &self,
        value: f64,
        outcome: Outcome,
        error_class: Option<ErrorClass>,
    ) {
        let mut attributes = Vec::new();

        attributes.push(KeyValue::new("outcome", outcome.to_string()));

        if let Some(error_class) = error_class {
            attributes.push(KeyValue::new("error_class", error_class.to_string()));
        }

        self.attempt_duration.record(value, &attributes);
    }
}

pub(crate) fn observe_queue<T, F>(
    meter: &Meter,
    sender: &mpsc::Sender<T>,
    name: String,
    description: String,
    attributes: Vec<KeyValue>,
    measure: F,
) -> ObservableGauge<u64>
where
    T: Send + 'static,
    F: Fn(&mpsc::Sender<T>) -> usize + Send + Sync + 'static,
{
    let weak_sender = sender.downgrade();

    meter
        .u64_observable_gauge(name)
        .with_description(description)
        .with_callback(move |observer| {
            if let Some(sender) = weak_sender.upgrade() {
                let value = measure(&sender);

                observer.observe(value as u64, &attributes);
            }
        })
        .build()
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use opentelemetry::metrics::MeterProvider;
    use opentelemetry_sdk::metrics::{
        InMemoryMetricExporter, SdkMeterProvider,
        data::{AggregatedMetrics, MetricData},
    };
    use tokio::time::timeout;

    use super::*;

    #[test]
    fn metrics_record_accepted_and_finalized_events() {
        let exporter = InMemoryMetricExporter::default();
        let provider = SdkMeterProvider::builder()
            .with_periodic_exporter(exporter.clone())
            .build();
        let meter = provider.meter("spool");
        let metrics = SpoolMetrics::new(&meter);

        for _ in 0..3 {
            metrics.record_accepted();
        }
        metrics.record_finalized(Outcome::Delivered, None);
        metrics.record_finalized(Outcome::Failed, Some(ErrorClass::Unavailable));
        metrics.record_finalized(Outcome::Failed, Some(ErrorClass::Unavailable));

        provider.force_flush().expect("failed to flush metrics");
        let exported = exporter
            .get_finished_metrics()
            .expect("failed to read exported metrics");
        let counter = |name: &str| {
            let metric = exported
                .iter()
                .flat_map(|resource| resource.scope_metrics())
                .flat_map(|scope| scope.metrics())
                .find(|metric| metric.name() == name)
                .expect("missing counter");
            let AggregatedMetrics::U64(MetricData::Sum(sum)) = metric.data() else {
                panic!("expected a u64 counter");
            };
            sum
        };

        let accepted: Vec<_> = counter("spool.events.accepted").data_points().collect();
        assert_eq!(accepted.len(), 1);
        assert_eq!(accepted[0].value(), 3);
        assert_eq!(accepted[0].attributes().count(), 0);

        let finalized: Vec<_> = counter("spool.events.finalized").data_points().collect();
        assert_eq!(finalized.len(), 2);
        for (outcome, expected) in [("delivered", 1), ("failed", 2)] {
            let point = finalized
                .iter()
                .find(|point| {
                    point
                        .attributes()
                        .any(|attribute| attribute == &KeyValue::new("outcome", outcome))
                })
                .expect("missing outcome attribute");
            assert_eq!(point.value(), expected);
        }

        provider.shutdown().expect("failed to shut down metrics");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn queue_observation_does_not_keep_channel_alive() {
        let exporter = InMemoryMetricExporter::default();
        let provider = SdkMeterProvider::builder()
            .with_periodic_exporter(exporter.clone())
            .build();
        let meter = provider.meter("spool");
        let (sender, mut receiver) = mpsc::channel::<u64>(2);
        let gauges = vec![observe_queue(
            &meter,
            &sender,
            "spool.queue.used_capacity".to_owned(),
            "Used or reserved queue capacity".to_owned(),
            vec![KeyValue::new("queue", "ingress")],
            |sender| sender.max_capacity().saturating_sub(sender.capacity()),
        )];
        sender.send(1).await.expect("failed to queue first message");
        sender
            .send(2)
            .await
            .expect("failed to queue second message");
        provider
            .force_flush()
            .expect("failed to collect queue gauge");

        let exported = exporter
            .get_finished_metrics()
            .expect("failed to read exported metrics");
        let metric = exported
            .iter()
            .flat_map(|resource| resource.scope_metrics())
            .flat_map(|scope| scope.metrics())
            .find(|metric| metric.name() == "spool.queue.used_capacity")
            .expect("missing queue gauge");
        let AggregatedMetrics::U64(MetricData::Gauge(gauge)) = metric.data() else {
            panic!("expected a u64 gauge");
        };
        let points: Vec<_> = gauge.data_points().collect();
        assert_eq!(points.len(), 1);
        assert_eq!(points[0].value(), 2);

        drop(sender);

        assert_eq!(receiver.recv().await, Some(1));
        assert_eq!(receiver.recv().await, Some(2));
        assert_eq!(
            timeout(Duration::from_secs(1), receiver.recv())
                .await
                .expect("observer kept the channel open"),
            None
        );

        drop(gauges);
        provider.shutdown().expect("failed to shut down metrics");
    }
}
