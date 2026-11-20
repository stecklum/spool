#[cfg(test)]
mod tests;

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
