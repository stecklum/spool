//! Owns the active broker configuration, validation and revision changes.
//! Readers borrow immutable snapshots. Only this service publishes a new revision.
mod document;
#[cfg(test)]
mod tests;
mod validation;

pub(super) use document::Document;
use document::{Webhook, read_setting};
use validation::prepare;

use std::{path::Path, sync::Arc};

use serde::Serialize;
use tokio::sync::{Mutex, watch};

use crate::broker::{
    operations::monitoring,
    security::{
        authorization::AuthorizationPolicy, oauth2::OAuth2Verifier, rate_limit::RateLimits,
    },
    store::{
        StoreError,
        actor::MessageStoreHandle,
        administration::{Audit, Resource},
    },
    webhook::WebhookBinding,
};

use super::scope::Scope;

#[derive(Debug)]
pub(super) enum ConfigurationError {
    Invalid(&'static str),
    Conflict(&'static str),
    Unavailable,
    Store(StoreError),
}

impl From<StoreError> for ConfigurationError {
    fn from(error: StoreError) -> Self {
        Self::Store(error)
    }
}

impl std::fmt::Display for ConfigurationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Invalid(message) | Self::Conflict(message) => f.write_str(message),
            Self::Unavailable => f.write_str("Broker configuration unavailable"),
            Self::Store(error) => std::fmt::Display::fmt(error, f),
        }
    }
}

impl std::error::Error for ConfigurationError {}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Revision {
    pub revision: i64,
    document: Document,
}

pub(in crate::broker) fn stored(
    path: &Path,
) -> Result<Option<(i64, Document)>, Box<dyn std::error::Error + Send + Sync>> {
    super::store::inspect::administration::latest_document(path)?
        .map(|(revision, document)| Ok((revision, serde_json::from_str(&document)?)))
        .transpose()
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
    revision: Arc<Mutex<Revision>>,
    active: watch::Sender<Arc<Active>>,
    store: MessageStoreHandle,
    outbound: Vec<String>,
    target_access: bool,
    monitoring_file: Option<Arc<str>>,
}

impl Configuration {
    pub(super) async fn revision(&self) -> Revision {
        self.revision.lock().await.clone()
    }

    pub(super) fn current(&self) -> Arc<Active> {
        self.active.borrow().clone()
    }

    pub(super) fn subscribe(&self) -> watch::Receiver<Arc<Active>> {
        self.active.subscribe()
    }

    pub(in crate::broker) async fn start(
        initial: Option<(i64, Document)>,
        store: MessageStoreHandle,
        outbound: Vec<String>,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        Self::start_with_access(initial, store, outbound, false, None).await
    }

    pub(in crate::broker) async fn start_target(
        initial: Option<(i64, Document)>,
        store: MessageStoreHandle,
        outbound: Vec<String>,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let monitoring_file = read_setting("SPOOL_MONITORING_CONFIG")?.map(Arc::from);
        Self::start_with_access(initial, store, outbound, true, monitoring_file).await
    }

    async fn start_with_access(
        initial: Option<(i64, Document)>,
        store: MessageStoreHandle,
        outbound: Vec<String>,
        target_access: bool,
        monitoring_file: Option<Arc<str>>,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let (mut revision, document) = match initial {
            Some(config) => config,
            None if target_access => (0, Document::from_deployment(true)?),
            None => (0, Document::from_env()?),
        };
        let allowed = target_access.then_some(outbound.as_slice());
        let active = prepare(
            &store,
            &document,
            None,
            allowed,
            target_access,
            monitoring_file.as_deref(),
        )
        .await?;
        if revision == 0 {
            let encoded = serde_json::to_string(&document)?;
            let audit = Audit {
                actor: "startup".into(),
                action: "configuration.import",
                target: "environment".into(),
            };
            revision = store.save_config(0, encoded, audit).await?;
        }
        let (active, _) = watch::channel(Arc::new(active));
        Ok(Self {
            revision: Arc::new(Mutex::new(Revision { revision, document })),
            active,
            store,
            outbound,
            target_access,
            monitoring_file,
        })
    }

    pub(super) fn monitoring_file(&self) -> Option<&str> {
        self.monitoring_file.as_deref()
    }

    pub(super) async fn validate(
        &self,
        document: &Document,
    ) -> Result<Arc<Active>, ConfigurationError> {
        let current = self.active.borrow().clone();
        if self.target_access
            && (document.authorization_toml != current.authorization_source
                || document.oauth2_toml != current.oauth2_source)
        {
            return Err(ConfigurationError::Invalid(
                "Manage authentication policy through the control socket.",
            ));
        }
        prepare(
            &self.store,
            document,
            Some(&current),
            Some(&self.outbound),
            self.target_access,
            self.monitoring_file(),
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
    ) -> Result<Revision, ConfigurationError> {
        let controller = self.clone();
        tokio::spawn(async move {
            controller
                .apply_inner(expected, document, audit, access_guard)
                .await
        })
        .await
        .map_err(|_| ConfigurationError::Unavailable)?
    }

    async fn apply_inner(
        &self,
        expected: i64,
        document: Document,
        audit: Audit,
        access_guard: Option<crate::broker::store::AccessGuard>,
    ) -> Result<Revision, ConfigurationError> {
        let mut current = self.revision.lock().await;
        if current.revision != expected {
            return Err(ConfigurationError::Conflict(
                "Configuration revision changed.",
            ));
        }
        let next = self.validate(&document).await?;
        let encoded =
            serde_json::to_string(&document).map_err(|_| ConfigurationError::Unavailable)?;
        let revision = self
            .store
            .with_access_guard(access_guard)
            .save_config(expected, encoded, audit)
            .await?;
        *current = Revision { revision, document };
        let monitoring_targets = next.monitoring.as_ref().map_or(0, Vec::len);
        let webhook_enabled = next.webhook.is_some();
        self.active.send_replace(next);
        tracing::info!(
            revision,
            previous_revision = expected,
            monitoring_targets,
            webhook_enabled,
            "Broker configuration applied"
        );
        Ok(current.clone())
    }

    pub(super) async fn delete(
        &self,
        resource: Resource,
        audit: Audit,
        target: Option<crate::broker::access::Access>,
        access_guard: Option<crate::broker::store::AccessGuard>,
    ) -> Result<(), ConfigurationError> {
        let controller = self.clone();
        tokio::spawn(async move {
            controller
                .delete_inner(resource, audit, target, access_guard)
                .await
        })
        .await
        .map_err(|_| ConfigurationError::Unavailable)?
    }

    async fn delete_inner(
        &self,
        resource: Resource,
        audit: Audit,
        target: Option<crate::broker::access::Access>,
        access_guard: Option<crate::broker::store::AccessGuard>,
    ) -> Result<(), ConfigurationError> {
        let current = self.revision.lock().await;
        if current
            .document
            .references(&resource, self.target_access, self.monitoring_file())
        {
            return Err(ConfigurationError::Conflict(
                "Remove the configuration reference before deleting this resource.",
            ));
        }
        self.store
            .with_access_guard(access_guard)
            .delete_resource(resource, audit, target.map(|access| access.subscribe()))
            .await?;
        Ok(())
    }
}
