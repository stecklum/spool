use crate::{
    broker::store::administration::{Resource, ResourceKind},
    config::read_bounded,
};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub(in crate::broker) struct Document {
    pub(super) authorization_toml: String,
    pub(super) oauth2_toml: String,
    pub(super) monitoring_toml: String,
    pub(super) webhook: Option<Webhook>,
    pub(super) history_targets: Vec<HistoryTarget>,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Webhook {
    pub(super) namespace: String,
    pub(super) target: String,
    pub(super) url: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct HistoryTarget {
    pub(super) namespace: String,
    pub(super) target: String,
}

impl Document {
    pub(in crate::broker) fn from_env() -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        Self::from_deployment(false)
    }

    pub(super) fn from_deployment(
        target_access: bool,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        Ok(Self {
            authorization_toml: if target_access {
                String::new()
            } else {
                read_setting("SPOOL_AUTHORIZATION_CONFIG")?.unwrap_or_default()
            },
            oauth2_toml: if target_access {
                String::new()
            } else {
                read_setting("SPOOL_OAUTH2_CONFIG")?.unwrap_or_default()
            },
            monitoring_toml: if target_access {
                String::new()
            } else {
                read_setting("SPOOL_MONITORING_CONFIG")?.unwrap_or_default()
            },
            webhook: std::env::var("SPOOL_WEBHOOK_URL").ok().map(|url| Webhook {
                namespace: std::env::var("SPOOL_WEBHOOK_NAMESPACE").unwrap_or_default(),
                target: std::env::var("SPOOL_WEBHOOK_TARGET").unwrap_or_default(),
                url,
            }),
            history_targets: Vec::new(),
        })
    }

    pub(super) fn references(
        &self,
        resource: &Resource,
        target_access: bool,
        monitoring_file: Option<&str>,
    ) -> bool {
        let ns = resource.namespace.as_str();
        let kind = resource.kind;
        let name = resource.name.as_str();
        let topic = resource
            .topic
            .as_ref()
            .map(|topic| topic.as_str())
            .unwrap_or("");
        let matches = |target: &str| match kind {
            ResourceKind::Namespace => true,
            ResourceKind::Queue => target.strip_prefix("queue:") == Some(name),
            ResourceKind::Topic => {
                target.strip_prefix("topic:") == Some(name)
                    || target
                        .strip_prefix("subscription:")
                        .and_then(|path| path.split_once('/'))
                        .is_some_and(|(topic, _)| topic == name)
            }
            ResourceKind::Subscription => {
                target
                    .strip_prefix("subscription:")
                    .and_then(|path| path.split_once('/'))
                    == Some((topic, name))
            }
        };
        let sections = [
            (!target_access).then_some((self.authorization_toml.as_str(), "applications")),
            (!target_access).then_some((self.oauth2_toml.as_str(), "bindings")),
            Some((self.monitoring_toml.as_str(), "targets")),
            monitoring_file.map(|file| (file, "targets")),
        ];
        for (text, section) in sections.into_iter().flatten() {
            let Ok(value) = toml::from_str::<toml::Value>(text) else {
                continue;
            };
            let Some(entries) = value.get(section).and_then(toml::Value::as_array) else {
                continue;
            };
            for row in entries {
                if row.get("namespace").and_then(toml::Value::as_str) != Some(ns) {
                    continue;
                }
                if kind == ResourceKind::Namespace
                    || row
                        .get("target")
                        .and_then(toml::Value::as_str)
                        .is_some_and(matches)
                    || ["publish", "consume"]
                        .iter()
                        .filter_map(|field| row.get(field).and_then(toml::Value::as_array))
                        .flatten()
                        .filter_map(toml::Value::as_str)
                        .any(matches)
                {
                    return true;
                }
            }
        }
        self.history_targets
            .iter()
            .any(|target| target.namespace == ns && matches(&target.target))
            || self
                .webhook
                .as_ref()
                .is_some_and(|target| target.namespace == ns && matches(&target.target))
    }
}

pub(super) fn read_setting(key: &str) -> std::io::Result<Option<String>> {
    std::env::var_os(key)
        .map(|path| read_bounded(&mut std::fs::File::open(path)?, 128 * 1024))
        .transpose()
}
