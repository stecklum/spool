use opentelemetry::{
    logs::{AnyValue, Severity},
    trace::TraceContextExt,
};
use opentelemetry_sdk::{logs::InMemoryLogExporter, trace::Sampler};
use tracing_opentelemetry::OpenTelemetrySpanExt;

use super::*;

#[test]
fn otel_log_bridge_preserves_severity_and_attributes() {
    let exporter = InMemoryLogExporter::default();
    let logger_provider = SdkLoggerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    let subscriber =
        tracing_subscriber::registry().with(OpenTelemetryTracingBridge::new(&logger_provider));

    tracing::subscriber::with_default(subscriber, || {
        tracing::warn!(
            event_id = 42_u64,
            attempt = 2_u64,
            error_class = "unavailable",
            "delivery attempt failed"
        );
    });

    logger_provider.force_flush().expect("failed to flush logs");
    let logs = exporter
        .get_emitted_logs()
        .expect("failed to read exported logs");
    assert_eq!(logs.len(), 1);
    let record = &logs[0].record;
    assert_eq!(record.severity_number(), Some(Severity::Warn));
    assert_eq!(record.severity_text(), Some("WARN"));
    assert_eq!(
        record.body(),
        Some(&AnyValue::String("delivery attempt failed".into()))
    );
    for (name, expected) in [
        ("event_id", AnyValue::Int(42)),
        ("attempt", AnyValue::Int(2)),
        ("error_class", AnyValue::String("unavailable".into())),
    ] {
        let actual = record
            .attributes_iter()
            .find(|(key, _)| key.as_str() == name)
            .map(|(_, value)| value);
        assert_eq!(actual, Some(&expected), "unexpected attribute {name}");
    }

    logger_provider
        .shutdown()
        .expect("failed to shut down logs");
}

#[test]
fn otel_logs_are_correlated_with_active_trace() {
    let exporter = InMemoryLogExporter::default();
    let logger_provider = SdkLoggerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    let trace_provider = SdkTracerProvider::builder()
        .with_sampler(Sampler::AlwaysOn)
        .build();
    let subscriber = tracing_subscriber::registry()
        .with(tracing_opentelemetry::layer().with_tracer(trace_provider.tracer("spool-test")))
        .with(OpenTelemetryTracingBridge::new(&logger_provider));

    let expected = tracing::subscriber::with_default(subscriber, || {
        let span = tracing::info_span!("delivery_attempt", event_id = 42_u64);
        let _entered = span.enter();
        let context = span.context();
        let span_context = context.span().span_context().clone();
        assert!(span_context.is_valid(), "expected a valid active span");

        tracing::warn!(
            event_id = 42_u64,
            attempt = 2_u64,
            error_class = "unavailable",
            "delivery attempt failed"
        );

        span_context
    });

    logger_provider.force_flush().expect("failed to flush logs");
    let logs = exporter
        .get_emitted_logs()
        .expect("failed to read exported logs");
    assert_eq!(logs.len(), 1);
    let actual = logs[0]
        .record
        .trace_context()
        .expect("missing trace context on exported log");
    assert_eq!(actual.trace_id, expected.trace_id());
    assert_eq!(actual.span_id, expected.span_id());

    logger_provider
        .shutdown()
        .expect("failed to shut down logs");
    trace_provider
        .shutdown()
        .expect("failed to shut down traces");
}

#[test]
fn local_capture_follows_the_active_subscriber() {
    let first = Arc::<Signals>::default();
    let second = Arc::<Signals>::default();
    let subscriber = |signals: &Arc<Signals>| {
        tracing_subscriber::registry().with(Some(InstalledCapture(Arc::downgrade(signals))))
    };
    let capture = || installed(Export::Off).signals;
    tracing::subscriber::with_default(subscriber(&first), || {
        assert!(Arc::ptr_eq(&capture(), &first));
        tracing::subscriber::with_default(subscriber(&second), || {
            assert!(Arc::ptr_eq(&capture(), &second));
        });
        assert!(Arc::ptr_eq(&capture(), &first));
    });
}
