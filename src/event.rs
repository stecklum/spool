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
    delivered: bool,
}

impl DeliveryReceipt {
    pub(crate) fn success(event_id: u64) -> Self {
        Self {
            event_id,
            delivered: true,
        }
    }

    pub(crate) fn event_id(&self) -> u64 {
        self.event_id
    }

    #[cfg(test)]
    pub(crate) fn is_delivered(&self) -> bool {
        self.delivered
    }
}
