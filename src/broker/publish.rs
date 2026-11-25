use std::time::SystemTime;

use super::message::MessageId;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PublishReceipt {
    message_id: MessageId,
    accepted_at: SystemTime,
    delivery_count: usize,
}

impl PublishReceipt {
    pub(super) fn new(
        message_id: MessageId,
        accepted_at: SystemTime,
        delivery_count: usize,
    ) -> Self {
        Self {
            message_id,
            accepted_at,
            delivery_count,
        }
    }

    pub(crate) fn message_id(&self) -> MessageId {
        self.message_id
    }

    pub(crate) fn accepted_at(&self) -> SystemTime {
        self.accepted_at
    }

    pub(crate) fn delivery_count(&self) -> usize {
        self.delivery_count
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PublishOutcome {
    Created(PublishReceipt),
    Existing(PublishReceipt),
}
