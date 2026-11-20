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
