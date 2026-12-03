use std::sync::atomic::{AtomicUsize, Ordering};

use tokio::sync::mpsc;

use super::*;

#[tokio::test(start_paused = true)]
async fn statistics_sampler_preserves_freshness_and_shutdown() {
    let shutdown = CancellationToken::new();
    let statistics = Statistics::enabled();
    assert_eq!(Statistics::default().response()["status"], "disabled");
    assert_eq!(statistics.response()["status"], "unavailable");
    let (events, mut started) = mpsc::unbounded_channel();
    let counter = Arc::new(AtomicUsize::new(0));
    let sampler = tokio::spawn(
        statistics
            .clone()
            .sample_loop(shutdown.clone(), move |stop| {
                let (allow, gate) = std::sync::mpsc::channel();
                let index = counter.fetch_add(1, Ordering::Relaxed);
                events.send((index, allow)).unwrap();
                move || {
                    gate.recv().unwrap();
                    assert_eq!(stop.is_cancelled(), index == 2);
                    if index == 1 {
                        Err(StoreError::StatisticsInterrupted)
                    } else {
                        Ok((1000 + index as i64, Vec::new()))
                    }
                }
            }),
    );

    let (index, release) = started.recv().await.unwrap();
    assert_eq!(index, 0);
    release.send(()).unwrap();
    while statistics.response()["status"] == "unavailable" {
        tokio::task::yield_now().await;
    }
    assert_eq!(statistics.response()["sampledAtUnixMs"], 1000);
    let (index, release) = started.recv().await.unwrap();
    assert_eq!(index, 1);
    tokio::time::advance(MAX_AGE).await;
    assert_eq!(statistics.response()["status"], "stale");
    assert!(started.try_recv().is_err());
    release.send(()).unwrap();
    let (index, release) = started.recv().await.unwrap();
    assert_eq!(index, 2);
    assert_eq!(statistics.response()["sampledAtUnixMs"], 1000);
    shutdown.cancel();
    tokio::task::yield_now().await;
    assert!(!sampler.is_finished());
    release.send(()).unwrap();
    sampler.await.unwrap().unwrap();
    assert_eq!(statistics.response()["sampledAtUnixMs"], 1000);
    assert!(started.try_recv().is_err());
}

#[tokio::test(start_paused = true)]
async fn statistics_sampler_logs_failure_and_recovery_without_repeating_the_warning() {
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
    let shutdown = CancellationToken::new();
    let statistics = Statistics::enabled();
    let invocations = AtomicUsize::new(0);
    let (progress, mut started) = mpsc::unbounded_channel();
    let sampler = tokio::spawn(
        statistics
            .clone()
            .sample_loop(shutdown.clone(), move |_| {
                let index = invocations.fetch_add(1, Ordering::Relaxed);
                progress.send(index).unwrap();
                move || match index {
                    0 | 1 => Err(StoreError::StatisticsInterrupted),
                    _ => Ok((1_000, Vec::new())),
                }
            })
            .with_subscriber(subscriber),
    );

    for index in 0..3 {
        assert_eq!(started.recv().await, Some(index));
    }
    while statistics.latest().is_none() {
        tokio::task::yield_now().await;
    }
    shutdown.cancel();
    sampler.await.unwrap().unwrap();

    let logs = exporter.get_emitted_logs().unwrap();
    let bodies: Vec<_> = logs.iter().map(|log| log.record.body().cloned()).collect();
    assert_eq!(
        bodies,
        [
            Some(AnyValue::String("Broker statistics sampling failed".into())),
            Some(AnyValue::String(
                "Broker statistics sampling recovered".into()
            )),
        ]
    );
    provider.shutdown().unwrap();
}
