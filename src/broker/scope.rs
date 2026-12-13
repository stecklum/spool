//! A validated resource selection shared by history, telemetry and inspection.
use serde::Deserialize;

pub(super) mod messages;

/// Authorised namespaces for operations that can span multiple resources.
/// Selecting a resource never expands the caller's access.
pub(in crate::broker) enum NamespaceAccess {
    All,
    Only(Vec<String>),
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(in crate::broker) struct Scope {
    pub namespace: Option<String>,
    pub kind: Option<String>,
    pub name: Option<String>,
    pub subscription: Option<String>,
}

impl Scope {
    pub(in crate::broker) fn validate(&self) -> Result<(), &'static str> {
        if self
            .namespace
            .as_deref()
            .is_some_and(|name| !valid_name(name))
            || self.name.as_deref().is_some_and(|name| !valid_name(name))
            || self
                .subscription
                .as_deref()
                .is_some_and(|name| !valid_name(name))
        {
            return Err("Invalid namespace or target name.");
        }
        match (
            self.kind.as_deref(),
            &self.namespace,
            &self.name,
            &self.subscription,
        ) {
            (None, _, None, None)
            | (Some("queue" | "topic"), Some(_), Some(_), None)
            | (Some("subscription"), Some(_), Some(_), Some(_)) => Ok(()),
            _ => Err("Select a namespace and a valid target."),
        }
    }

    pub(in crate::broker) fn key(&self) -> String {
        match (&self.namespace, &self.kind, &self.name, &self.subscription) {
            (Some(ns), Some(kind), Some(name), Some(sub)) => format!("{ns}/{kind}/{name}/{sub}"),
            (Some(ns), Some(kind), Some(name), _) => format!("{ns}/{kind}/{name}"),
            (Some(ns), _, _, _) => format!("{ns}/all"),
            _ => "broker".into(),
        }
    }
}

pub(in crate::broker) fn valid_name(name: &str) -> bool {
    name.parse::<crate::broker::message::EntityName>().is_ok()
}

// Flattened URL query fields arrive as strings, including numeric filters.
pub(in crate::broker) fn query_number<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: std::str::FromStr,
    T::Err: std::fmt::Display,
{
    Option::<String>::deserialize(deserializer)?
        .map(|value| value.parse().map_err(serde::de::Error::custom))
        .transpose()
}
