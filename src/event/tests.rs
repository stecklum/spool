use opentelemetry::trace::{SpanContext, SpanId, TraceContextExt, TraceFlags, TraceId, TraceState};
use tokio::sync::mpsc;

use super::*;

#[tokio::test(flavor = "current_thread")]
async fn trace_context_propagates_through_event_channel() {
    let expected = SpanContext::new(
        TraceId::from_hex("4bf92f3577b34da6a3ce929d0e0e4736").unwrap(),
        SpanId::from_hex("00f067aa0ba902b7").unwrap(),
        TraceFlags::SAMPLED,
        true,
        TraceState::default(),
    );
    let context = Context::new().with_remote_span_context(expected.clone());
    let envelope = TracedEvent::new(context, Event::new(42, "invoice.created"));
    let (sender, mut receiver) = mpsc::channel::<TracedEvent>(1);

    sender
        .send(envelope)
        .await
        .expect("failed to send envelope");
    let received = receiver.recv().await.expect("missing envelope");

    assert!(received.context.span().span_context().is_valid());
    assert_eq!(received.context.span().span_context(), &expected);
    assert_eq!(received.event.id(), 42);
    assert_eq!(received.event.topic(), "invoice.created");
}
