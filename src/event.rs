use opentelemetry::Context;

#[derive(Debug)]
pub(crate) struct Event {
    id: u64,
    topic: String,
}

impl Event {
    pub(crate) fn new(id: u64, topic: &str) -> Self {
        Self {
            id,
            topic: String::from(topic),
        }
    }

    pub(crate) fn id(&self) -> u64 {
        self.id
    }

    pub(crate) fn topic(&self) -> &str {
        &self.topic
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct DeliveryReceipt {
    event_id: u64,
}

impl DeliveryReceipt {
    pub(crate) fn success(event_id: u64) -> Self {
        Self { event_id }
    }

    pub(crate) fn event_id(&self) -> u64 {
        self.event_id
    }
}

#[derive(Debug)]
pub(crate) struct TracedEvent {
    pub(crate) context: Context,
    pub(crate) event: Event,
}

impl TracedEvent {
    pub(crate) fn new(context: Context, event: Event) -> Self {
        Self { context, event }
    }
}

#[cfg(test)]
mod tests {
    use opentelemetry::trace::{
        SpanContext, SpanId, TraceContextExt, TraceFlags, TraceId, TraceState,
    };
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
}
