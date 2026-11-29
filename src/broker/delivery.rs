use std::{fmt, num::NonZeroU64, time::SystemTime};

use uuid::{Uuid, Variant};

#[cfg(test)]
use crate::broker::message::MessageId;
use crate::broker::message::{EntityName, StoredMessage};
use crate::broker::retry::DeadLetterReason;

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

impl DeliveryTarget {
    pub(crate) fn parse_reference(value: &str) -> Option<Self> {
        match value.split_once(':')? {
            ("queue", name) => Some(Self::Queue(name.parse().ok()?)),
            ("subscription", path) => {
                let (topic, subscription) = path.split_once('/')?;
                Some(Self::Subscription {
                    topic: topic.parse().ok()?,
                    subscription: subscription.parse().ok()?,
                })
            }
            _ => None,
        }
    }
}

#[cfg(test)]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct DeliveryKey {
    message_id: MessageId,
    target: DeliveryTarget,
}

#[cfg(test)]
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct DeliveryId(NonZeroU64);

impl DeliveryId {
    pub(crate) fn as_u64(self) -> u64 {
        self.0.get()
    }
}

impl TryFrom<u64> for DeliveryId {
    type Error = InvalidDeliveryId;

    fn try_from(value: u64) -> Result<Self, Self::Error> {
        NonZeroU64::new(value)
            .filter(|id| id.get() <= i64::MAX as u64)
            .map(Self)
            .ok_or(InvalidDeliveryId)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct InvalidDeliveryId;

impl fmt::Display for InvalidDeliveryId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("delivery ID must be in 1..=i64::MAX")
    }
}

impl std::error::Error for InvalidDeliveryId {}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct LeaseToken(Uuid);

impl LeaseToken {
    pub(crate) fn generate() -> Self {
        Self(Uuid::new_v4())
    }

    pub(crate) fn as_bytes(&self) -> &[u8; 16] {
        self.0.as_bytes()
    }

    pub(crate) fn to_wire_string(self) -> String {
        self.0.hyphenated().to_string()
    }

    pub(crate) fn try_from_wire(value: &str) -> Result<Self, InvalidLeaseToken> {
        let uuid = Uuid::parse_str(value).map_err(|_| InvalidLeaseToken)?;
        if uuid.get_version_num() != 4
            || uuid.get_variant() != Variant::RFC4122
            || uuid.hyphenated().encode_lower(&mut Uuid::encode_buffer()) != value
        {
            return Err(InvalidLeaseToken);
        }
        Ok(Self(uuid))
    }
}

#[derive(Debug)]
pub(crate) struct InvalidLeaseToken;

impl fmt::Debug for LeaseToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("LeaseToken([REDACTED])")
    }
}

pub(crate) struct LeaseSettlement {
    pub(crate) namespace: EntityName,
    pub(crate) delivery_id: DeliveryId,
    pub(crate) token: LeaseToken,
}

impl LeaseSettlement {
    pub(crate) fn new(namespace: EntityName, delivery_id: DeliveryId, token: LeaseToken) -> Self {
        Self {
            namespace,
            delivery_id,
            token,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CompleteStatus {
    Completed,
    LeaseLost,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CompleteResult {
    pub(crate) delivery_id: DeliveryId,
    pub(crate) status: CompleteStatus,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct Lease {
    token: LeaseToken,
    expires_at: SystemTime,
}

impl Lease {
    pub(super) fn new(token: LeaseToken, expires_at: SystemTime) -> Self {
        Self { token, expires_at }
    }

    pub(crate) fn token(&self) -> LeaseToken {
        self.token
    }

    pub(crate) fn expires_at(&self) -> SystemTime {
        self.expires_at
    }
}

pub(crate) struct LeasedDelivery {
    id: DeliveryId,
    namespace: EntityName,
    target: DeliveryTarget,
    message: StoredMessage,
    lease: Lease,
    attempt_count: NonZeroU64,
}

pub(crate) struct DeadLetter {
    id: DeliveryId,
    namespace: EntityName,
    target: DeliveryTarget,
    message: StoredMessage,
    attempt_count: u64,
    reason: DeadLetterReason,
    dead_lettered_at: SystemTime,
}

impl DeadLetter {
    pub(super) fn new(
        id: DeliveryId,
        namespace: EntityName,
        target: DeliveryTarget,
        message: StoredMessage,
        attempt_count: u64,
        reason: DeadLetterReason,
        dead_lettered_at: SystemTime,
    ) -> Self {
        Self {
            id,
            namespace,
            target,
            message,
            attempt_count,
            reason,
            dead_lettered_at,
        }
    }

    pub(crate) fn id(&self) -> DeliveryId {
        self.id
    }

    #[allow(
        dead_code,
        reason = "Keeps the original consumer scope for in-process callers"
    )]
    pub(crate) fn namespace(&self) -> &EntityName {
        &self.namespace
    }

    #[allow(
        dead_code,
        reason = "Keeps the original consumer scope for in-process callers"
    )]
    pub(crate) fn target(&self) -> &DeliveryTarget {
        &self.target
    }

    pub(crate) fn message(&self) -> &StoredMessage {
        &self.message
    }

    pub(crate) fn attempt_count(&self) -> u64 {
        self.attempt_count
    }

    pub(crate) fn reason(&self) -> DeadLetterReason {
        self.reason
    }

    pub(crate) fn dead_lettered_at(&self) -> SystemTime {
        self.dead_lettered_at
    }
}

impl LeasedDelivery {
    pub(super) fn new(
        id: DeliveryId,
        namespace: EntityName,
        target: DeliveryTarget,
        message: StoredMessage,
        lease: Lease,
        attempt_count: NonZeroU64,
    ) -> Self {
        Self {
            id,
            namespace,
            target,
            message,
            lease,
            attempt_count,
        }
    }

    pub(crate) fn id(&self) -> DeliveryId {
        self.id
    }

    pub(crate) fn namespace(&self) -> &EntityName {
        &self.namespace
    }

    #[allow(
        dead_code,
        reason = "Keeps the original consumer scope for in-process callers"
    )]
    pub(crate) fn target(&self) -> &DeliveryTarget {
        &self.target
    }

    pub(crate) fn message(&self) -> &StoredMessage {
        &self.message
    }

    pub(crate) fn lease(&self) -> Lease {
        self.lease
    }

    pub(crate) fn attempt_count(&self) -> NonZeroU64 {
        self.attempt_count
    }
}
