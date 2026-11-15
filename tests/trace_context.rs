use axum::http::{HeaderMap, HeaderValue};
use opentelemetry::{Context, propagation::TextMapPropagator, trace::TraceContextExt};
use opentelemetry_http::{HeaderExtractor, HeaderInjector};
use opentelemetry_sdk::propagation::TraceContextPropagator;

#[test]
fn http_traceparent_roundtrip() {
    let mut incoming = HeaderMap::new();
    incoming.insert(
        "traceparent",
        HeaderValue::from_static("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"),
    );
    incoming.insert("tracestate", HeaderValue::from_static("spool=roundtrip"));
    let propagator = TraceContextPropagator::new();

    let context = propagator.extract_with_context(&Context::new(), &HeaderExtractor(&incoming));

    let span = context.span();
    let span_context = span.span_context();
    assert!(span_context.is_valid());
    assert_eq!(
        span_context.trace_id().to_string(),
        "4bf92f3577b34da6a3ce929d0e0e4736"
    );
    assert_eq!(span_context.span_id().to_string(), "00f067aa0ba902b7");
    assert!(span_context.is_sampled());
    assert!(span_context.is_remote());
    assert_eq!(span_context.trace_state().header(), "spool=roundtrip");

    let mut outgoing = HeaderMap::new();
    propagator.inject_context(&context, &mut HeaderInjector(&mut outgoing));

    assert_eq!(outgoing, incoming);
}
