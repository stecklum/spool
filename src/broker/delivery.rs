use crate::broker::message::{EntityName, MessageId};

#[cfg(test)]
mod tests;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum DeliveryTarget {
    Queue(EntityName),
    Subscription {
        topic: EntityName,
        subscription: EntityName,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct DeliveryKey {
    message_id: MessageId,
    target: DeliveryTarget,
}

impl DeliveryKey {
    pub(crate) fn new(message_id: MessageId, target: DeliveryTarget) -> Self {
        Self { message_id, target }
    }

    pub(crate) fn message_id(&self) -> &MessageId {
        &self.message_id
    }

    pub(crate) fn target(&self) -> &DeliveryTarget {
        &self.target
    }
}
