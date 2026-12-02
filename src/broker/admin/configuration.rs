use std::{path::Path, sync::Arc};

use reqwest::Url;
use rusqlite::{Connection, OpenFlags, OptionalExtension};
use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex, watch};

use crate::broker::{
    delivery::DeliveryTarget,
    operations::monitoring,
    security::{
        authorization::AuthorizationPolicy,
        oauth2::{OAuth2Config, OAuth2Verifier},
        rate_limit::RateLimits,
    },
    store::{
        StoreError,
        actor::MessageStoreHandle,
        administration::{Audit, Resource, ResourceKind},
    },
    webhook::WebhookBinding,
};

use super::{AdminError, inspect::Scope, read_bounded};

#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub(in crate::broker) struct Document {
    authorization_toml: String,
    oauth2_toml: String,
    monitoring_toml: String,
    webhook: Option<Webhook>,
    history_targets: Vec<HistoryTarget>,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Webhook {
    namespace: String,
    target: String,
    url: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct HistoryTarget {
    namespace: String,
    target: String,
}

impl Document {
    pub(in crate::broker) fn from_env() -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        Self::from_deployment(false)
    }

    fn from_deployment(
        target_access: bool,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        fn file(key: &str) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
            match std::env::var(key) {
                Ok(path) => Ok(read_bounded(&mut std::fs::File::open(path)?, 128 * 1024)?),
                Err(std::env::VarError::NotPresent) => Ok(String::new()),
                Err(error) => Err(error.into()),
            }
        }
        Ok(Self {
            authorization_toml: if target_access {
                String::new()
            } else {
                file("SPOOL_AUTHORIZATION_CONFIG")?
            },
            oauth2_toml: if target_access {
                String::new()
            } else {
                file("SPOOL_OAUTH2_CONFIG")?
            },
            monitoring_toml: file("SPOOL_MONITORING_CONFIG")?,
            webhook: std::env::var("SPOOL_WEBHOOK_URL").ok().map(|url| Webhook {
                namespace: std::env::var("SPOOL_WEBHOOK_NAMESPACE").unwrap_or_default(),
                target: std::env::var("SPOOL_WEBHOOK_TARGET").unwrap_or_default(),
                url,
            }),
            history_targets: Vec::new(),
        })
    }

    fn references(&self, resource: &Resource, target_access: bool) -> bool {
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
            (!target_access).then_some((&self.authorization_toml, "applications")),
            (!target_access).then_some((&self.oauth2_toml, "bindings")),
            Some((&self.monitoring_toml, "targets")),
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

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Revision {
    pub revision: i64,
    document: Document,
}

pub(in crate::broker) fn stored(path: &Path) -> rusqlite::Result<Option<(i64, Document)>> {
    if !path.is_file() {
        return Ok(None);
    }
    let db = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    db.busy_timeout(std::time::Duration::from_secs(1))?;
    let exists = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='admin_config')",
        [],
        |row| row.get::<_, bool>(0),
    )?;
    if !exists {
        return Ok(None);
    }
    let revision = db
        .query_row(
            "SELECT revision,document FROM admin_config ORDER BY revision DESC LIMIT 1",
            [],
            |row| {
                let json = row.get::<_, String>(1)?;
                let document = serde_json::from_str(&json).map_err(|error| {
                    rusqlite::Error::FromSqlConversionFailure(
                        1,
                        rusqlite::types::Type::Text,
                        Box::new(error),
                    )
                })?;
                Ok((row.get(0)?, document))
            },
        )
        .optional()?;
    Ok(revision)
}

pub(in crate::broker) struct Active {
    pub authorization: Arc<AuthorizationPolicy>,
    pub oauth2: Option<Arc<OAuth2Verifier>>,
    pub limits: Arc<RateLimits>,
    pub webhook: Option<WebhookBinding>,
    pub monitoring: Option<Vec<monitoring::Target>>,
    pub(super) history: Vec<Scope>,
    oauth2_source: String,
    authorization_source: String,
    webhook_source: Option<Webhook>,
}

#[derive(Clone)]
pub(in crate::broker) struct Configuration {
    pub(super) revision: Arc<Mutex<Revision>>,
    pub active: watch::Sender<Arc<Active>>,
    store: MessageStoreHandle,
    outbound: Vec<String>,
    target_access: bool,
}

impl Configuration {
    pub(in crate::broker) async fn start(
        initial: Option<(i64, Document)>,
        store: MessageStoreHandle,
        outbound: Vec<String>,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        Self::start_with_access(initial, store, outbound, false).await
    }

    pub(in crate::broker) async fn start_target(
        initial: Option<(i64, Document)>,
        store: MessageStoreHandle,
        outbound: Vec<String>,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        Self::start_with_access(initial, store, outbound, true).await
    }

    async fn start_with_access(
        initial: Option<(i64, Document)>,
        store: MessageStoreHandle,
        outbound: Vec<String>,
        target_access: bool,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let (mut revision, document) = match initial {
            Some(config) => config,
            None if target_access => (0, Document::from_deployment(true)?),
            None => (0, Document::from_env()?),
        };
        let allowed = target_access.then_some(outbound.as_slice());
        let active = prepare(&store, &document, None, allowed, target_access).await?;
        if revision == 0 {
            let encoded = serde_json::to_string(&document)?;
            let audit = Audit {
                actor: "startup".into(),
                action: "configuration.import",
                target: "environment".into(),
            };
            revision = store
                .administer(move |store| {
                    store.save_config(0, &encoded, &audit).map(|id| (id, false))
                })
                .await?;
        }
        let (active, _) = watch::channel(Arc::new(active));
        Ok(Self {
            revision: Arc::new(Mutex::new(Revision { revision, document })),
            active,
            store,
            outbound,
            target_access,
        })
    }

    pub(super) async fn validate(&self, document: &Document) -> Result<Arc<Active>, AdminError> {
        let current = self.active.borrow().clone();
        if self.target_access
            && (document.authorization_toml != current.authorization_source
                || document.oauth2_toml != current.oauth2_source)
        {
            return Err(AdminError::Invalid(
                "Manage authentication policy through the control socket.",
            ));
        }
        prepare(
            &self.store,
            document,
            Some(&current),
            Some(&self.outbound),
            self.target_access,
        )
        .await
        .map(Arc::new)
    }

    pub(super) async fn apply(
        &self,
        expected: i64,
        document: Document,
        audit: Audit,
        access_guard: Option<crate::broker::store::AccessGuard>,
    ) -> Result<Revision, AdminError> {
        let controller = self.clone();
        tokio::spawn(async move {
            controller
                .apply_inner(expected, document, audit, access_guard)
                .await
        })
        .await
        .map_err(|_| AdminError::Unavailable)?
    }

    async fn apply_inner(
        &self,
        expected: i64,
        document: Document,
        audit: Audit,
        access_guard: Option<crate::broker::store::AccessGuard>,
    ) -> Result<Revision, AdminError> {
        let mut current = self.revision.lock().await;
        if current.revision != expected {
            return Err(AdminError::Conflict("Configuration revision changed."));
        }
        let next = self.validate(&document).await?;
        let encoded = serde_json::to_string(&document).map_err(|_| AdminError::Unavailable)?;
        let revision = self
            .store
            .with_access_guard(access_guard)
            .administer(move |store| {
                store
                    .save_config(expected, &encoded, &audit)
                    .map(|id| (id, false))
            })
            .await?;
        *current = Revision { revision, document };
        self.active.send_replace(next);
        Ok(current.clone())
    }

    pub(super) async fn delete(
        &self,
        resource: Resource,
        audit: Audit,
        target: Option<crate::broker::access::Access>,
        access_guard: Option<crate::broker::store::AccessGuard>,
    ) -> Result<(), AdminError> {
        let controller = self.clone();
        tokio::spawn(async move {
            controller
                .delete_inner(resource, audit, target, access_guard)
                .await
        })
        .await
        .map_err(|_| AdminError::Unavailable)?
    }

    async fn delete_inner(
        &self,
        resource: Resource,
        audit: Audit,
        target: Option<crate::broker::access::Access>,
        access_guard: Option<crate::broker::store::AccessGuard>,
    ) -> Result<(), AdminError> {
        let current = self.revision.lock().await;
        if current.document.references(&resource, self.target_access) {
            return Err(AdminError::Conflict(
                "Remove the configuration reference before deleting this resource.",
            ));
        }
        self.store
            .with_access_guard(access_guard)
            .administer(move |store| {
                if target.is_some_and(|access| access.snapshot().references_resource(&resource)) {
                    return Err(StoreError::AdminConflict);
                }
                store
                    .resource(resource, Vec::new(), false, true, &audit)
                    .map(|()| ((), false))
            })
            .await?;
        Ok(())
    }
}

async fn prepare(
    store: &MessageStoreHandle,
    document: &Document,
    previous: Option<&Active>,
    outbound: Option<&[String]>,
    target_access: bool,
) -> Result<Active, AdminError> {
    let authorization = if target_access {
        AuthorizationPolicy::default()
    } else {
        AuthorizationPolicy::parse(document.authorization_toml.as_bytes())
            .map_err(AdminError::Invalid)?
    };
    let oauth2 = if target_access || document.oauth2_toml.trim().is_empty() {
        None
    } else {
        Some(OAuth2Config::parse(document.oauth2_toml.as_bytes()).map_err(AdminError::Invalid)?)
    };
    let monitoring = if document.monitoring_toml.trim().is_empty() {
        None
    } else {
        Some(monitoring::parse(document.monitoring_toml.as_bytes()).map_err(AdminError::Invalid)?)
    };
    let webhook = document
        .webhook
        .as_ref()
        .map(|setting| {
            let namespace = setting
                .namespace
                .parse()
                .map_err(|_| AdminError::Invalid("Invalid webhook namespace."))?;
            let target = DeliveryTarget::parse_reference(&setting.target)
                .ok_or(AdminError::Invalid("Invalid webhook target."))?;
            WebhookBinding::try_new(namespace, target, &setting.url)
                .map_err(|_| AdminError::Invalid("Invalid webhook URL."))
        })
        .transpose()?;
    for namespace in authorization
        .namespaces()
        .chain(oauth2.iter().flat_map(|config| config.namespaces()))
    {
        store.get_namespace(namespace.clone()).await.map_err(|error| {
            configuration_reference(error, "Application authorization or broker OAuth 2.0 references a missing namespace. Create it before applying this configuration.")
        })?;
    }
    for target in monitoring.iter().flatten() {
        store
            .require_delivery_target(target.namespace.clone(), target.target.clone())
            .await
            .map_err(|error| {
                configuration_reference(
                    error,
                    "Statistics monitoring references a missing queue or subscription.",
                )
            })?;
    }
    if let Some(binding) = &webhook {
        store
            .require_delivery_target(binding.namespace().clone(), binding.target().clone())
            .await
            .map_err(|error| {
                configuration_reference(
                    error,
                    "Webhook delivery references a missing queue or subscription.",
                )
            })?;
    }
    let mut history = Vec::new();
    if document.history_targets.len() > 32 {
        return Err(AdminError::Invalid(
            "At most 32 historical targets are supported.",
        ));
    }
    for target in &document.history_targets {
        let (kind, target_name) = target
            .target
            .split_once(':')
            .ok_or(AdminError::Invalid("Invalid history target."))?;
        let (name, subscription) = if kind == "subscription" {
            let (topic, sub) = target_name
                .split_once('/')
                .ok_or(AdminError::Invalid("Invalid history subscription."))?;
            (topic, Some(sub.to_owned()))
        } else {
            (target_name, None)
        };
        let scope = Scope {
            namespace: Some(target.namespace.clone()),
            kind: Some(kind.to_owned()),
            name: Some(name.to_owned()),
            subscription,
        };
        scope.validate()?;
        if history.contains(&scope) {
            return Err(AdminError::Invalid("Duplicate history target."));
        }
        if kind == "topic" {
            store
                .require_topic_for_admin(
                    target
                        .namespace
                        .parse()
                        .map_err(|_| AdminError::Invalid("Invalid namespace."))?,
                    name.parse()
                        .map_err(|_| AdminError::Invalid("Invalid topic."))?,
                )
                .await
                .map_err(|error| {
                    configuration_reference(
                        error,
                        "Telemetry history references a topic that does not exist.",
                    )
                })?;
        } else {
            store
                .require_delivery_target(
                    target
                        .namespace
                        .parse()
                        .map_err(|_| AdminError::Invalid("Invalid namespace."))?,
                    DeliveryTarget::parse_reference(&target.target)
                        .ok_or(AdminError::Invalid("Invalid history target."))?,
                )
                .await
                .map_err(|error| {
                    configuration_reference(
                        error,
                        "Telemetry history references a missing queue or subscription.",
                    )
                })?;
        }
        history.push(scope);
    }
    let unchanged_oauth =
        previous.is_some_and(|active| active.oauth2_source == document.oauth2_toml);
    let unchanged_webhook =
        previous.is_some_and(|active| active.webhook_source == document.webhook);
    if let Some(allowed) = outbound {
        if !unchanged_oauth && let Some(config) = &oauth2 {
            require_origin(config.key_endpoint(), allowed)?;
        }
        if !unchanged_webhook && let Some(binding) = &webhook {
            require_origin(binding.endpoint(), allowed)?;
        }
    }
    let oauth2 = match (oauth2, previous.filter(|_| unchanged_oauth)) {
        (_, Some(active)) => active.oauth2.clone(),
        (Some(config), None) => Some(Arc::new(OAuth2Verifier::load(config).await.map_err(
            |_| AdminError::Invalid("Could not verify the configured OAuth2 JWKS endpoint."),
        )?)),
        (None, None) => None,
    };
    let limits = Arc::new(
        previous
            .map(|config| config.limits.reconfigured(&authorization))
            .unwrap_or_else(|| RateLimits::new(&authorization)),
    );
    Ok(Active {
        authorization: Arc::new(authorization),
        oauth2,
        limits,
        webhook,
        monitoring,
        history,
        oauth2_source: document.oauth2_toml.clone(),
        authorization_source: document.authorization_toml.clone(),
        webhook_source: document.webhook.clone(),
    })
}

fn configuration_reference(error: StoreError, message: &'static str) -> AdminError {
    match error {
        StoreError::NamespaceNotFound | StoreError::TopicNotFound | StoreError::TargetNotFound => {
            AdminError::Invalid(message)
        }
        error => error.into(),
    }
}

fn require_origin(url: &Url, allowed: &[String]) -> Result<(), AdminError> {
    if allowed
        .iter()
        .any(|allowed| *allowed == url.origin().ascii_serialization())
    {
        Ok(())
    } else {
        Err(AdminError::Invalid(
            "Add this destination to SPOOL_ADMIN_OUTBOUND_ORIGINS before applying it.",
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn managed_configuration_ignores_inactive_authentication_references() {
        let queue = Resource {
            kind: ResourceKind::Queue,
            namespace: "demo".parse().unwrap(),
            name: "jobs".parse().unwrap(),
            topic: None,
        };
        let mut document = Document {
            authorization_toml: r#"
[[applications]]
namespace = "demo"
publish = ["queue:jobs"]
"#
            .into(),
            ..Document::default()
        };
        assert!(document.references(&queue, false));
        assert!(!document.references(&queue, true));

        document.monitoring_toml = r#"
[[targets]]
namespace = "demo"
target = "queue:jobs"
"#
        .into();
        assert!(document.references(&queue, true));
    }
}
