use std::{collections::BTreeMap, fmt::Display, num::NonZeroU64, str::FromStr, time::SystemTime};

#[cfg(test)]
pub(super) mod tests;

pub(crate) const MAX_PAYLOAD_BYTES: usize = 256 * 1024;
pub(crate) const MAX_HEADER_BYTES: usize = 8 * 1024;
pub(crate) const DEDUPLICATION_PROPERTY: &str = "spool-deduplication-key";
pub(crate) const BLOCKED_HEADER_NAMES: &[&str] = &[
    "authorization",
    "cookie",
    "set-cookie",
    "traceparent",
    "tracestate",
];

#[derive(Debug)]
pub(crate) enum MessageError {
    InvalidMessageId,
    InvalidEntityName,
    InvalidSubject,
    PayloadTooLarge { actual: usize, maximum: usize },
    TooManyHeaders,
    InvalidHeaderName,
    InvalidHeaderValue,
    DuplicateHeader,
    HeadersTooLarge,
    InvalidCorrelationId,
    InvalidDeduplicationKey,
    InvalidOrderingKey,
    InvalidTtl,
}

impl Display for MessageError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            MessageError::InvalidMessageId => write!(f, "invalid message id"),
            MessageError::InvalidEntityName => write!(f, "invalid entity name"),
            MessageError::InvalidSubject => write!(f, "invalid subject"),
            MessageError::PayloadTooLarge { actual, maximum } => {
                write!(
                    f,
                    "payload too large: actual: {}B, maximum: {}B",
                    actual, maximum
                )
            }
            MessageError::TooManyHeaders => write!(f, "too many message headers"),
            MessageError::InvalidHeaderName => write!(f, "invalid header name"),
            MessageError::InvalidHeaderValue => write!(f, "invalid header value"),
            MessageError::DuplicateHeader => write!(f, "duplicate header name"),
            MessageError::HeadersTooLarge => write!(f, "headers too large"),
            MessageError::InvalidCorrelationId => write!(f, "invalid correlation id"),
            MessageError::InvalidDeduplicationKey => write!(f, "invalid deduplication key"),
            MessageError::InvalidOrderingKey => write!(f, "invalid queue ordering key"),
            MessageError::InvalidTtl => {
                write!(f, "message TTL must be between 1 second and 7 days")
            }
        }
    }
}

impl std::error::Error for MessageError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct MessageId(NonZeroU64);

impl MessageId {
    pub(crate) fn as_u64(self) -> u64 {
        self.0.get()
    }
}

impl TryFrom<u64> for MessageId {
    type Error = MessageError;

    fn try_from(value: u64) -> Result<Self, Self::Error> {
        if value == 0 || value > i64::MAX as u64 {
            return Err(MessageError::InvalidMessageId);
        }

        let Some(message_id) = NonZeroU64::new(value) else {
            return Err(MessageError::InvalidMessageId);
        };

        Ok(Self(message_id))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct EntityName(String);

impl EntityName {
    pub(crate) fn as_str(&self) -> &str {
        &self.0
    }
}

impl FromStr for EntityName {
    type Err = MessageError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let mut bytes = value.bytes();

        if !(1..=64).contains(&bytes.len()) {
            return Err(MessageError::InvalidEntityName);
        }

        if let Some(first_byte) = bytes.next()
            && !first_byte.is_ascii_lowercase()
        {
            return Err(MessageError::InvalidEntityName);
        }

        if value.split('.').any(|segment| segment.is_empty()) {
            return Err(MessageError::InvalidEntityName);
        }

        if !bytes.all(|byte| {
            byte.is_ascii_lowercase()
                || byte.is_ascii_digit()
                || byte == b'_'
                || byte == b'-'
                || byte == b'.'
        }) {
            return Err(MessageError::InvalidEntityName);
        }

        Ok(Self(value.to_owned()))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct MessageSubject(String);

impl MessageSubject {
    pub(crate) fn as_str(&self) -> &str {
        &self.0
    }
}

impl FromStr for MessageSubject {
    type Err = MessageError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        if value.len() <= 128
            && value.split('.').all(|segment| {
                !segment.is_empty()
                    && segment
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
            })
        {
            Ok(Self(value.to_owned()))
        } else {
            Err(MessageError::InvalidSubject)
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum PublishTarget {
    Queue(EntityName),
    Topic(EntityName),
}

impl PublishTarget {
    pub(crate) fn kind(&self) -> &'static str {
        match self {
            Self::Queue(_) => "queue",
            Self::Topic(_) => "topic",
        }
    }

    pub(crate) fn entity_name(&self) -> &str {
        match self {
            PublishTarget::Queue(entity_name) => entity_name.as_str(),
            PublishTarget::Topic(entity_name) => entity_name.as_str(),
        }
    }
}

impl Display for PublishTarget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.kind())
    }
}

#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) struct MessageHeaders {
    values: BTreeMap<String, String>,
}

impl MessageHeaders {
    pub(crate) fn try_from_publish_entries(
        entries: Vec<(String, String)>,
    ) -> Result<Self, MessageError> {
        let headers = Self::try_from_entries(entries)?;
        if headers.values.contains_key(DEDUPLICATION_PROPERTY) {
            return Err(MessageError::InvalidHeaderName);
        }
        Ok(headers)
    }

    pub(crate) fn try_from_entries(entries: Vec<(String, String)>) -> Result<Self, MessageError> {
        if entries.iter().len() > 32 {
            return Err(MessageError::TooManyHeaders);
        }

        let header_size: usize = entries
            .iter()
            .map(|(key, value)| key.len() + value.len())
            .sum();

        if header_size > MAX_HEADER_BYTES {
            return Err(MessageError::HeadersTooLarge);
        }

        let mut values: BTreeMap<String, String> = BTreeMap::new();

        for (key, value) in entries {
            if BLOCKED_HEADER_NAMES.contains(&key.as_str()) {
                return Err(MessageError::InvalidHeaderName);
            }

            if !(1..=64).contains(&key.len())
                || key.bytes().any(|byte| {
                    !(byte.is_ascii_lowercase()
                        || byte.is_ascii_digit()
                        || matches!(byte, b'_' | b'-'))
                })
            {
                return Err(MessageError::InvalidHeaderName);
            }

            if value.len() > 1024 || value.chars().any(char::is_control) {
                return Err(MessageError::InvalidHeaderValue);
            }

            if values.insert(key, value).is_some() {
                return Err(MessageError::DuplicateHeader);
            }
        }

        Ok(MessageHeaders { values })
    }

    pub(crate) fn values(&self) -> &BTreeMap<String, String> {
        &self.values
    }
}

#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) struct MessageMetadata {
    headers: MessageHeaders,
    correlation_id: Option<String>,
    deduplication_key: Option<String>,
}

impl MessageMetadata {
    pub(crate) fn try_new(
        headers: MessageHeaders,
        correlation_id: Option<String>,
        deduplication_key: Option<String>,
    ) -> Result<Self, MessageError> {
        if let Some(ref correlation_id) = correlation_id {
            let valid = !correlation_id.is_empty()
                && correlation_id.len() <= 128
                && correlation_id
                    .bytes()
                    .all(|byte| (0x20..=0x7E).contains(&byte));

            if !valid {
                return Err(MessageError::InvalidCorrelationId);
            }
        }

        if let Some(ref deduplication_key) = deduplication_key
            && (deduplication_key.len() > 128
                || deduplication_key.is_empty()
                || deduplication_key.bytes().any(|byte| {
                    !byte.is_ascii_alphanumeric() && !matches!(byte, b'-' | b'_' | b'.')
                }))
        {
            return Err(MessageError::InvalidDeduplicationKey);
        }

        Ok(Self {
            headers,
            correlation_id,
            deduplication_key,
        })
    }

    pub(crate) fn headers(&self) -> &MessageHeaders {
        &self.headers
    }

    pub(crate) fn correlation_id(&self) -> &Option<String> {
        &self.correlation_id
    }

    pub(crate) fn deduplication_key(&self) -> &Option<String> {
        &self.deduplication_key
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct MessageTtl(u64);

impl MessageTtl {
    const MIN_MS: u64 = 1_000;
    const MAX_MS: u64 = 604_800_000;

    pub(crate) fn as_millis(self) -> u64 {
        self.0
    }
}

impl TryFrom<u64> for MessageTtl {
    type Error = MessageError;

    fn try_from(value: u64) -> Result<Self, Self::Error> {
        if (Self::MIN_MS..=Self::MAX_MS).contains(&value) {
            Ok(Self(value))
        } else {
            Err(MessageError::InvalidTtl)
        }
    }
}

#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) struct NewMessage {
    target: PublishTarget,
    subject: MessageSubject,
    content_type: mime::Mime,
    payload: bytes::Bytes,
    metadata: MessageMetadata,
    ttl: Option<MessageTtl>,
    scheduled_at_unix_ms: Option<i64>,
    ordering_key: Option<String>,
}

impl NewMessage {
    pub(crate) fn try_new(
        target: PublishTarget,
        subject: MessageSubject,
        content_type: mime::Mime,
        payload: bytes::Bytes,
        metadata: MessageMetadata,
    ) -> Result<Self, MessageError> {
        if payload.len() > MAX_PAYLOAD_BYTES {
            return Err(MessageError::PayloadTooLarge {
                actual: payload.len(),
                maximum: MAX_PAYLOAD_BYTES,
            });
        }

        Ok(Self {
            target,
            subject,
            content_type,
            payload,
            metadata,
            ttl: None,
            scheduled_at_unix_ms: None,
            ordering_key: None,
        })
    }

    pub(crate) fn with_ordering_key(mut self, key: String) -> Result<Self, MessageError> {
        if !matches!(self.target, PublishTarget::Queue(_))
            || !(1..=128).contains(&key.len())
            || !key.bytes().all(|byte| byte.is_ascii_graphic())
        {
            return Err(MessageError::InvalidOrderingKey);
        }
        self.ordering_key = Some(key);
        Ok(self)
    }

    pub(crate) fn ordering_key(&self) -> Option<&str> {
        self.ordering_key.as_deref()
    }

    pub(crate) fn with_ttl(mut self, ttl: MessageTtl) -> Self {
        self.ttl = Some(ttl);
        self
    }

    pub(crate) fn with_schedule(mut self, scheduled_at_unix_ms: i64) -> Self {
        self.scheduled_at_unix_ms = Some(scheduled_at_unix_ms);
        self
    }

    pub(crate) fn scheduled_at_unix_ms(&self) -> Option<i64> {
        self.scheduled_at_unix_ms
    }

    pub(crate) fn ttl(&self) -> Option<MessageTtl> {
        self.ttl
    }

    pub(crate) fn target(&self) -> &PublishTarget {
        &self.target
    }

    pub(crate) fn subject(&self) -> &MessageSubject {
        &self.subject
    }

    pub(crate) fn content_type(&self) -> &mime::Mime {
        &self.content_type
    }

    pub(crate) fn payload(&self) -> &bytes::Bytes {
        &self.payload
    }

    pub(crate) fn metadata(&self) -> &MessageMetadata {
        &self.metadata
    }
}

pub(crate) struct StoredMessage {
    id: MessageId,
    accepted_at: SystemTime,
    message: NewMessage,
}

impl StoredMessage {
    pub(crate) fn new(id: MessageId, accepted_at: SystemTime, message: NewMessage) -> Self {
        Self {
            id,
            accepted_at,
            message,
        }
    }

    pub(crate) fn id(&self) -> MessageId {
        self.id
    }

    pub(crate) fn accepted_at(&self) -> SystemTime {
        self.accepted_at
    }

    pub(crate) fn message(&self) -> &NewMessage {
        &self.message
    }
}
