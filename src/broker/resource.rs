use std::{
    collections::HashSet,
    fmt::{self, Display},
};

use crate::routing::TopicPattern;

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
            parsed.push(pattern.parse().map_err(|_| ResourceError::InvalidFilter)?);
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
pub(crate) struct Page<T> {
    items: Vec<T>,
    next_after: Option<EntityName>,
}

impl<T> Page<T> {
    pub(crate) fn new(items: Vec<T>, next_after: Option<EntityName>) -> Self {
        Self { items, next_after }
    }

    pub(crate) fn into_parts(self) -> (Vec<T>, Option<EntityName>) {
        (self.items, self.next_after)
    }
}
