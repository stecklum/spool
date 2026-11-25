use std::{
    collections::HashSet,
    error::Error,
    fmt::{self, Display},
    str::FromStr,
};

use reqwest::Url;
use serde::Deserialize;

use crate::config::parse_delivery_url;

#[cfg(test)]
mod tests;

#[derive(Debug)]
pub(crate) enum RoutingError {
    InvalidToml {
        offset: Option<usize>,
    },
    NoDestinations,
    InvalidDestination,
    DuplicateDestinationId(DestinationId),
    InvalidUrl {
        destination: DestinationId,
        reason: &'static str,
    },
    NoTopicFilters(DestinationId),
    InvalidTopicPattern,
}

impl Display for RoutingError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidToml {
                offset: Some(offset),
            } => {
                write!(f, "invalid routing TOML syntax or fields at byte {offset}")
            }
            Self::InvalidToml { offset: None } => {
                f.write_str("invalid routing TOML syntax or fields")
            }
            Self::NoDestinations => f.write_str("routing configuration must specify a destination"),
            Self::InvalidDestination => f.write_str("invalid destination ID"),
            Self::DuplicateDestinationId(id) => write!(f, "duplicate destination ID {id}"),
            Self::InvalidUrl {
                destination,
                reason,
            } => {
                write!(f, "invalid URL for destination {destination}: {reason}")
            }
            Self::NoTopicFilters(id) => write!(f, "destination {id} must specify a topic filter"),
            Self::InvalidTopicPattern => f.write_str("invalid topic filter pattern"),
        }
    }
}

impl Error for RoutingError {}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct DestinationId(String);

impl DestinationId {
    pub(crate) fn as_str(&self) -> &str {
        &self.0
    }
}

impl Display for DestinationId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl TryFrom<String> for DestinationId {
    type Error = RoutingError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        let mut bytes = value.bytes();

        if !(1..=64).contains(&bytes.len()) {
            return Err(RoutingError::InvalidDestination);
        }

        if bytes.next().is_some_and(|byte| !byte.is_ascii_lowercase()) {
            return Err(RoutingError::InvalidDestination);
        }

        if !bytes.all(is_valid_destination_byte_format) {
            return Err(RoutingError::InvalidDestination);
        }

        Ok(Self(value))
    }
}

fn is_valid_destination_byte_format(byte: u8) -> bool {
    byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_' || byte == b'-'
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
    type Err = RoutingError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        if value == "*" {
            return Ok(Self::Any);
        }

        let prefix = value.strip_suffix(".*");
        let topic = prefix.unwrap_or(value);
        if !is_valid_topic(topic) {
            return Err(RoutingError::InvalidTopicPattern);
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

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawRoutingFile {
    destinations: Vec<RawDestination>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawDestination {
    id: String,
    url: String,
    topics: Vec<String>,
}

pub(crate) struct Destination {
    id: DestinationId,
    url: Url,
    patterns: Vec<TopicPattern>,
}

#[cfg_attr(
    not(test),
    expect(dead_code, reason = "delivery plans start in chapter 38")
)]
impl Destination {
    pub(crate) fn id(&self) -> &DestinationId {
        &self.id
    }

    pub(crate) fn url(&self) -> &Url {
        &self.url
    }
}

pub(crate) struct RoutingTable {
    destinations: Vec<Destination>,
}

impl RoutingTable {
    pub(crate) fn from_toml(content: &str) -> Result<Self, RoutingError> {
        // TOML errors can include the original config, including URL credentials.
        let raw = toml::from_str::<RawRoutingFile>(content).map_err(|error| {
            RoutingError::InvalidToml {
                offset: error.span().map(|span| span.start),
            }
        })?;
        Self::try_from(raw)
    }

    pub(crate) fn len(&self) -> usize {
        self.destinations.len()
    }

    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "delivery plans start in chapter 38")
    )]
    pub(crate) fn destinations_for(&self, topic: &str) -> Vec<&Destination> {
        self.destinations
            .iter()
            .filter(|destination| {
                destination
                    .patterns
                    .iter()
                    .any(|pattern| pattern.matches(topic))
            })
            .collect()
    }
}

impl TryFrom<RawRoutingFile> for RoutingTable {
    type Error = RoutingError;

    fn try_from(raw: RawRoutingFile) -> Result<Self, Self::Error> {
        if raw.destinations.is_empty() {
            return Err(RoutingError::NoDestinations);
        }

        let mut ids = HashSet::with_capacity(raw.destinations.len());
        let mut destinations = Vec::with_capacity(raw.destinations.len());

        for raw in raw.destinations {
            let id = DestinationId::try_from(raw.id)?;
            if !ids.insert(id.clone()) {
                return Err(RoutingError::DuplicateDestinationId(id));
            }
            if raw.topics.is_empty() {
                return Err(RoutingError::NoTopicFilters(id));
            }

            let url = parse_delivery_url(&raw.url).map_err(|reason| RoutingError::InvalidUrl {
                destination: id.clone(),
                reason,
            })?;
            let patterns = raw
                .topics
                .iter()
                .map(|topic| topic.parse())
                .collect::<Result<_, _>>()?;

            destinations.push(Destination { id, url, patterns });
        }

        Ok(Self { destinations })
    }
}
