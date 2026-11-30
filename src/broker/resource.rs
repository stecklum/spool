use std::{
    collections::HashSet,
    fmt::{self, Display},
    str::FromStr,
};

use super::message::{EntityName, MessageSubject, PublishTarget};

#[cfg(test)]
mod tests;

const MAX_FILTERS: usize = 32;
const MAX_FILTER_BYTES: usize = 128;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct EntityKey {
    namespace: EntityName,
    target: PublishTarget,
}

impl EntityKey {
    pub(crate) fn new(namespace: EntityName, target: PublishTarget) -> Self {
        Self { namespace, target }
    }

    pub(crate) fn namespace(&self) -> &EntityName {
        &self.namespace
    }

    pub(crate) fn target(&self) -> &PublishTarget {
        &self.target
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct SubscriptionKey {
    namespace: EntityName,
    topic: EntityName,
    subscription: EntityName,
}

impl SubscriptionKey {
    pub(crate) fn new(namespace: EntityName, topic: EntityName, subscription: EntityName) -> Self {
        Self {
            namespace,
            topic,
            subscription,
        }
    }

    pub(crate) fn namespace(&self) -> &EntityName {
        &self.namespace
    }

    pub(crate) fn topic(&self) -> &EntityName {
        &self.topic
    }

    pub(crate) fn subscription(&self) -> &EntityName {
        &self.subscription
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SubscriptionDefinition {
    key: SubscriptionKey,
    patterns: Vec<TopicPattern>,
}

impl SubscriptionDefinition {
    pub(crate) fn try_new(
        key: SubscriptionKey,
        patterns: Vec<String>,
    ) -> Result<Self, ResourceError> {
        if patterns.is_empty() {
            return Err(ResourceError::NoFilters);
        }
        if patterns.len() > MAX_FILTERS {
            return Err(ResourceError::TooManyFilters);
        }

        let mut seen = HashSet::with_capacity(patterns.len());
        let mut parsed = Vec::with_capacity(patterns.len());
        for pattern in &patterns {
            if pattern.len() > MAX_FILTER_BYTES {
                return Err(ResourceError::FilterTooLong);
            }
            if !seen.insert(pattern.as_str()) {
                return Err(ResourceError::DuplicateFilter);
            }
            parsed.push(pattern.parse()?);
        }

        Ok(Self {
            key,
            patterns: parsed,
        })
    }

    pub(crate) fn key(&self) -> &SubscriptionKey {
        &self.key
    }

    pub(crate) fn patterns(&self) -> &[TopicPattern] {
        &self.patterns
    }

    pub(crate) fn matches_subject(&self, subject: &MessageSubject) -> bool {
        self.patterns
            .iter()
            .any(|pattern| pattern.matches(subject.as_str()))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TopicName(String);

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum TopicPattern {
    Any,
    Exact(TopicName),
    Prefix(TopicName),
}

impl FromStr for TopicPattern {
    type Err = ResourceError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        if value == "*" {
            return Ok(Self::Any);
        }

        let prefix = value.strip_suffix(".*");
        let topic = prefix.unwrap_or(value);
        if !is_valid_topic(topic) {
            return Err(ResourceError::InvalidFilter);
        }

        let topic = TopicName(topic.to_owned());
        Ok(if prefix.is_some() {
            Self::Prefix(topic)
        } else {
            Self::Exact(topic)
        })
    }
}

impl Display for TopicPattern {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Any => f.write_str("*"),
            Self::Exact(topic) => f.write_str(&topic.0),
            Self::Prefix(topic) => write!(f, "{}.*", topic.0),
        }
    }
}

impl TopicPattern {
    pub(crate) fn matches(&self, topic: &str) -> bool {
        match self {
            Self::Any => is_valid_topic(topic),
            Self::Exact(exact) => topic == exact.0,
            Self::Prefix(prefix) => topic
                .strip_prefix(prefix.0.as_str())
                .and_then(|rest| rest.strip_prefix('.'))
                .is_some_and(is_valid_topic),
        }
    }
}

fn is_valid_topic(topic: &str) -> bool {
    topic.split('.').all(|segment| {
        !segment.is_empty()
            && segment
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
    })
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ResourceError {
    NoFilters,
    TooManyFilters,
    FilterTooLong,
    InvalidFilter,
    DuplicateFilter,
}

impl Display for ResourceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoFilters => f.write_str("subscription must have at least one filter"),
            Self::TooManyFilters => {
                write!(f, "subscription can have at most {MAX_FILTERS} filters")
            }
            Self::FilterTooLong => write!(
                f,
                "subscription filter can have at most {MAX_FILTER_BYTES} bytes"
            ),
            Self::InvalidFilter => f.write_str("invalid subscription filter syntax"),
            Self::DuplicateFilter => f.write_str("duplicate subscription filter"),
        }
    }
}

impl std::error::Error for ResourceError {}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Page<T, C = EntityName> {
    items: Vec<T>,
    next_after: Option<C>,
}

impl<T, C> Page<T, C> {
    pub(crate) fn new(items: Vec<T>, next_after: Option<C>) -> Self {
        Self { items, next_after }
    }

    pub(crate) fn into_parts(self) -> (Vec<T>, Option<C>) {
        (self.items, self.next_after)
    }
}
