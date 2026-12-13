use std::{
    collections::{HashMap, HashSet},
    fmt,
    sync::Arc,
};

use serde::Deserialize;
use tokio::sync::watch;

use super::{
    delivery::DeliveryTarget,
    message::{EntityName, PublishTarget},
    security::{
        authorization::{AuthorizationPolicy, RawApplication},
        rate_limit::RateLimits,
    },
    store::{
        StoreError,
        actor::MessageStoreHandle,
        administration::{Audit, Resource, ResourceKind},
    },
};

pub(super) mod authentication;
mod config;
pub(super) mod local;

#[cfg(all(unix, feature = "amqp"))]
pub(super) use config::AmqpConfig;
pub(crate) use config::{AccessConfig, ApiKeyConfig, DataConfig, OAuthProfile, OidcConfig};

pub(crate) const MAX_POLICY_BYTES: usize = 128 * 1024;
const MAX_BINDINGS: usize = 256;

#[derive(Debug)]
pub(crate) enum AccessError {
    Invalid(&'static str),
    Unavailable(StoreError),
    Conflict,
}

impl fmt::Display for AccessError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(message) => formatter.write_str(message),
            Self::Unavailable(error) => {
                write!(formatter, "authentication policy unavailable: {error}")
            }
            Self::Conflict => formatter.write_str("authentication policy revision changed"),
        }
    }
}

impl std::error::Error for AccessError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Unavailable(error) => Some(error),
            _ => None,
        }
    }
}

impl From<StoreError> for AccessError {
    fn from(error: StoreError) -> Self {
        match error {
            StoreError::AdminConflict => Self::Conflict,
            StoreError::NamespaceNotFound => {
                Self::Invalid("policy references an unknown namespace")
            }
            StoreError::TargetNotFound | StoreError::TopicNotFound => {
                Self::Invalid("policy references an unknown messaging target")
            }
            error => Self::Unavailable(error),
        }
    }
}

#[derive(Clone)]
pub(crate) struct Access {
    store: MessageStoreHandle,
    config: Arc<AccessConfig>,
    active: watch::Sender<Arc<Snapshot>>,
    amqp_instance: Option<uuid::Uuid>,
}

impl Access {
    pub(crate) async fn start(
        store: MessageStoreHandle,
        config: Arc<AccessConfig>,
    ) -> Result<Self, AccessError> {
        let saved = store.load_access_policy().await?;
        let initial = match saved {
            Some((revision, document)) => {
                let snapshot = Snapshot::parse(revision, &document)?;
                snapshot.validate_profiles(&config)?;
                snapshot
            }
            None => Snapshot::empty(),
        };
        let (active, _) = watch::channel(Arc::new(initial));
        let amqp_instance = config.amqp.as_ref().map(|_| uuid::Uuid::new_v4());
        Ok(Self {
            store,
            config,
            active,
            amqp_instance,
        })
    }

    pub(in crate::broker) fn amqp_instance(&self) -> Option<uuid::Uuid> {
        self.amqp_instance
    }

    pub(crate) fn snapshot(&self) -> Arc<Snapshot> {
        self.active.borrow().clone()
    }

    pub(crate) fn subscribe(&self) -> watch::Receiver<Arc<Snapshot>> {
        self.active.subscribe()
    }

    pub(crate) fn api_key_config(&self) -> &ApiKeyConfig {
        &self.config.data.api_keys
    }

    pub(crate) async fn apply(
        &self,
        expected: i64,
        document: String,
        actor: String,
    ) -> Result<i64, AccessError> {
        let next = Snapshot::parse(0, &document)?;
        next.validate_profiles(&self.config)?;
        let update = PendingPolicy {
            expected,
            document,
            next,
            active: self.active.clone(),
        };
        let audit = Audit {
            actor,
            action: "auth.policy.apply",
            target: "authentication policy".to_owned(),
        };
        self.store
            .apply_access_policy(update, audit)
            .await
            .map_err(AccessError::from)
    }
}

/// Prepared off the storage thread. Activation runs on it so that even a
/// disconnected caller cannot leave the live policy behind the committed one.
pub(super) struct PendingPolicy {
    expected: i64,
    document: String,
    next: Snapshot,
    active: watch::Sender<Arc<Snapshot>>,
}

impl PendingPolicy {
    pub(super) fn commit(
        mut self,
        persist: impl FnOnce(i64, &str, &Snapshot) -> Result<i64, StoreError>,
    ) -> Result<i64, StoreError> {
        let current = self.active.borrow().clone();
        if current.revision != self.expected {
            return Err(StoreError::AdminConflict);
        }
        self.next.limits = Arc::new(current.limits.reconfigured(&self.next.authorization));
        let revision = persist(self.expected, &self.document, &self.next)?;
        self.next.revision = revision;
        self.active.send_replace(Arc::new(self.next));
        tracing::info!(
            revision,
            previous_revision = self.expected,
            "Broker access policy applied"
        );
        Ok(revision)
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq)]
pub(crate) enum ManagementPermission {
    #[serde(rename = "queue:list")]
    QueueList,
    #[serde(rename = "queue:create")]
    QueueCreate,
    #[serde(rename = "queue:pause")]
    QueuePause,
    #[serde(rename = "topic:list")]
    TopicList,
    #[serde(rename = "topic:create")]
    TopicCreate,
    #[serde(rename = "subscription:list")]
    SubscriptionList,
    #[serde(rename = "subscription:create")]
    SubscriptionCreate,
    #[serde(rename = "subscription:pause")]
    SubscriptionPause,
    #[serde(rename = "retry:read")]
    RetryRead,
    #[serde(rename = "retry:write")]
    RetryWrite,
    #[serde(rename = "history:read")]
    HistoryRead,
    #[serde(rename = "retention:read")]
    RetentionRead,
    #[serde(rename = "retention:write")]
    RetentionWrite,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ConsoleRole {
    Viewer,
    Operator,
    Admin,
}

pub(crate) struct ConsoleGrant {
    pub role: ConsoleRole,
    pub namespace: Option<EntityName>,
}

type WorkloadIdentity = (String, String, String);
type WorkloadTarget = (EntityName, EntityName);
type ManagementGrants = HashMap<EntityName, HashSet<ManagementPermission>>;

pub(crate) struct Snapshot {
    pub revision: i64,
    pub authorization: Arc<AuthorizationPolicy>,
    pub limits: Arc<RateLimits>,
    data: HashMap<WorkloadIdentity, WorkloadTarget>,
    management: HashMap<WorkloadIdentity, ManagementGrants>,
    console: HashMap<(String, String), Vec<ConsoleGrant>>,
    blocked_jwks_keys: HashMap<String, HashSet<String>>,
}

impl Snapshot {
    pub(in crate::broker) fn empty() -> Self {
        let authorization = Arc::new(AuthorizationPolicy::default());
        let limits = Arc::new(RateLimits::new(&authorization));
        Self {
            revision: 0,
            authorization,
            limits,
            data: HashMap::new(),
            management: HashMap::new(),
            console: HashMap::new(),
            blocked_jwks_keys: HashMap::new(),
        }
    }

    pub(in crate::broker) fn parse(revision: i64, document: &str) -> Result<Self, AccessError> {
        if document.len() > MAX_POLICY_BYTES {
            return Err(AccessError::Invalid(
                "authentication policy exceeds 128 KiB",
            ));
        }
        let raw: RawPolicy = toml::from_str(document)
            .map_err(|_| AccessError::Invalid("invalid policy TOML or permission"))?;
        if raw.version != 1
            || raw.data_oauth_bindings.len() > MAX_BINDINGS
            || raw.management_oauth_bindings.len() > MAX_BINDINGS
            || raw.console_grants.len() > MAX_BINDINGS
            || raw.blocked_jwks_keys.len() > MAX_BINDINGS
        {
            return Err(AccessError::Invalid(
                "unsupported policy version or too many bindings",
            ));
        }

        let authorization = Arc::new(
            AuthorizationPolicy::from_applications(raw.applications)
                .map_err(AccessError::Invalid)?,
        );
        if authorization.identities().any(|identity| {
            identity
                .application()
                .as_str()
                .starts_with(super::security::authorization::INTERNAL_WEBHOOK_APPLICATION_PREFIX)
        }) {
            return Err(AccessError::Invalid("reserved application name"));
        }
        let mut data = HashMap::new();
        let mut management: HashMap<_, ManagementGrants> = HashMap::new();
        let mut console: HashMap<_, Vec<ConsoleGrant>> = HashMap::new();
        let mut blocked_jwks_keys: HashMap<_, HashSet<_>> = HashMap::new();

        for binding in raw.data_oauth_bindings {
            let identity = workload_identity(binding.issuer, binding.subject, binding.client_id)?;
            if !authorization.contains_application(&binding.namespace, &binding.application) {
                return Err(AccessError::Invalid(
                    "data binding references an unknown application",
                ));
            }
            if data
                .insert(identity, (binding.namespace, binding.application))
                .is_some()
            {
                return Err(AccessError::Invalid("duplicate data workload binding"));
            }
        }
        for binding in raw.management_oauth_bindings {
            let identity = workload_identity(binding.issuer, binding.subject, binding.client_id)?;
            let permission_count = binding.permissions.len();
            let permissions: HashSet<_> = binding.permissions.into_iter().collect();
            if permissions.is_empty() || permissions.len() != permission_count {
                return Err(AccessError::Invalid(
                    "empty or duplicate management permissions",
                ));
            }
            if management
                .entry(identity)
                .or_default()
                .insert(binding.namespace, permissions)
                .is_some()
            {
                return Err(AccessError::Invalid(
                    "duplicate management namespace binding",
                ));
            }
        }
        for entry in raw.console_grants {
            config::validate_issuer(&entry.issuer)?;
            if !config::valid_external_id(&entry.subject) {
                return Err(AccessError::Invalid("invalid console subject"));
            }
            let namespace = match (entry.scope, entry.namespace) {
                (ConsoleScope::Broker, None) => None,
                (ConsoleScope::Namespace, Some(namespace)) => Some(
                    namespace
                        .parse()
                        .map_err(|_| AccessError::Invalid("invalid console namespace"))?,
                ),
                _ => {
                    return Err(AccessError::Invalid(
                        "console scope and namespace do not match",
                    ));
                }
            };
            let grants = console.entry((entry.issuer, entry.subject)).or_default();
            if grants.iter().any(|grant| grant.namespace == namespace) {
                return Err(AccessError::Invalid("duplicate console grant"));
            }
            grants.push(ConsoleGrant {
                role: entry.role,
                namespace,
            });
        }
        for entry in raw.blocked_jwks_keys {
            config::validate_issuer(&entry.issuer)?;
            if !(1..=128).contains(&entry.key_id.len())
                || !entry.key_id.bytes().all(|byte| byte.is_ascii_graphic())
            {
                return Err(AccessError::Invalid("invalid blocked JWKS key ID"));
            }
            if !blocked_jwks_keys
                .entry(entry.issuer)
                .or_default()
                .insert(entry.key_id)
            {
                return Err(AccessError::Invalid("duplicate blocked JWKS key ID"));
            }
        }
        let limits = Arc::new(RateLimits::new(&authorization));
        Ok(Self {
            revision,
            authorization,
            limits,
            data,
            management,
            console,
            blocked_jwks_keys,
        })
    }

    fn validate_profiles(&self, config: &AccessConfig) -> Result<(), AccessError> {
        if self.data.keys().any(|(issuer, _, _)| {
            config
                .data
                .oauth2
                .as_ref()
                .is_none_or(|profile| profile.issuer != *issuer)
        }) || self.management.keys().any(|(issuer, _, _)| {
            config
                .management
                .as_ref()
                .is_none_or(|profile| profile.oauth2.issuer != *issuer)
        }) || self.console.keys().any(|(issuer, _)| {
            config
                .management
                .as_ref()
                .is_none_or(|profile| profile.oidc.issuer != *issuer)
        }) {
            return Err(AccessError::Invalid(
                "policy binding references an unconfigured issuer",
            ));
        }
        let data_clients: HashSet<_> = self
            .data
            .keys()
            .map(|(issuer, _, client)| (issuer, client))
            .collect();
        if self
            .management
            .keys()
            .any(|(issuer, _, client)| data_clients.contains(&(issuer, client)))
        {
            return Err(AccessError::Invalid(
                "data and management require separate OAuth clients",
            ));
        }
        if let Some(management) = &config.management
            && self
                .data
                .keys()
                .chain(self.management.keys())
                .any(|(issuer, _, client)| {
                    *issuer == management.oidc.issuer && *client == management.oidc.client_id
                })
        {
            return Err(AccessError::Invalid(
                "console requires a separate OIDC client",
            ));
        }
        if self.blocked_jwks_keys.keys().any(|issuer| {
            config
                .data
                .oauth2
                .as_ref()
                .is_none_or(|profile| profile.issuer != *issuer)
                && config
                    .management
                    .as_ref()
                    .is_none_or(|profile| profile.oauth2.issuer != *issuer)
        }) {
            return Err(AccessError::Invalid(
                "blocked JWKS key references an unconfigured issuer",
            ));
        }
        Ok(())
    }

    pub(crate) fn key_is_blocked(&self, issuer: &str, key_id: &str) -> bool {
        self.blocked_jwks_keys
            .get(issuer)
            .is_some_and(|keys| keys.contains(key_id))
    }

    pub(crate) fn data_identity(
        &self,
        issuer: &str,
        subject: &str,
        client_id: &str,
    ) -> Option<&WorkloadTarget> {
        self.data.get(&external_key(issuer, subject, client_id))
    }

    pub(crate) fn management_allowed(
        &self,
        issuer: &str,
        subject: &str,
        client_id: &str,
        namespace: &EntityName,
        permission: ManagementPermission,
    ) -> bool {
        self.management
            .get(&external_key(issuer, subject, client_id))
            .and_then(|grants| grants.get(namespace))
            .is_some_and(|grants| grants.contains(&permission))
    }

    pub(crate) fn console_grants(&self, issuer: &str, subject: &str) -> Option<&[ConsoleGrant]> {
        self.console
            .get(&(issuer.to_owned(), subject.to_owned()))
            .map(Vec::as_slice)
    }

    pub(crate) fn all_console_grants(&self) -> impl Iterator<Item = (&str, &str, &ConsoleGrant)> {
        self.console.iter().flat_map(|((issuer, subject), grants)| {
            grants
                .iter()
                .map(move |grant| (issuer.as_str(), subject.as_str(), grant))
        })
    }

    pub(crate) fn namespaces(&self) -> impl Iterator<Item = &EntityName> {
        self.authorization
            .namespaces()
            .chain(self.management.values().flat_map(HashMap::keys))
            .chain(
                self.console
                    .values()
                    .flatten()
                    .filter_map(|grant| grant.namespace.as_ref()),
            )
    }

    pub(in crate::broker) fn references_resource(&self, resource: &Resource) -> bool {
        if resource.kind == ResourceKind::Namespace {
            return self
                .namespaces()
                .any(|namespace| namespace == &resource.namespace);
        }
        self.authorization.grants().any(|(identity, grants)| {
            identity.namespace() == &resource.namespace
                && (grants.publish.iter().any(|target| match target {
                    PublishTarget::Queue(name) => {
                        resource.kind == ResourceKind::Queue && name == &resource.name
                    }
                    PublishTarget::Topic(name) => {
                        resource.kind == ResourceKind::Topic && name == &resource.name
                    }
                }) || grants.consume.iter().any(|target| match target {
                    DeliveryTarget::Queue(name) => {
                        resource.kind == ResourceKind::Queue && name == &resource.name
                    }
                    DeliveryTarget::Subscription {
                        topic,
                        subscription,
                    } => {
                        (resource.kind == ResourceKind::Topic && topic == &resource.name)
                            || (resource.kind == ResourceKind::Subscription
                                && Some(topic) == resource.topic.as_ref()
                                && subscription == &resource.name)
                    }
                }))
        })
    }
}

fn external_key(issuer: &str, subject: &str, client_id: &str) -> WorkloadIdentity {
    (issuer.to_owned(), subject.to_owned(), client_id.to_owned())
}

fn workload_identity(
    issuer: String,
    subject: String,
    client_id: String,
) -> Result<WorkloadIdentity, AccessError> {
    config::validate_issuer(&issuer)?;
    if !config::valid_external_id(&subject) || !config::valid_external_id(&client_id) {
        return Err(AccessError::Invalid(
            "invalid workload subject or client ID",
        ));
    }
    Ok((issuer, subject, client_id))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawPolicy {
    version: u8,
    #[serde(default)]
    applications: Vec<RawApplication>,
    #[serde(default)]
    data_oauth_bindings: Vec<RawDataBinding>,
    #[serde(default)]
    management_oauth_bindings: Vec<RawManagementBinding>,
    #[serde(default)]
    console_grants: Vec<RawConsoleGrant>,
    #[serde(default)]
    blocked_jwks_keys: Vec<RawBlockedKey>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawBlockedKey {
    issuer: String,
    key_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawDataBinding {
    issuer: String,
    subject: String,
    client_id: String,
    #[serde(deserialize_with = "entity")]
    namespace: EntityName,
    #[serde(deserialize_with = "entity")]
    application: EntityName,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawManagementBinding {
    issuer: String,
    subject: String,
    client_id: String,
    #[serde(deserialize_with = "entity")]
    namespace: EntityName,
    permissions: Vec<ManagementPermission>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawConsoleGrant {
    issuer: String,
    subject: String,
    role: ConsoleRole,
    scope: ConsoleScope,
    namespace: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum ConsoleScope {
    Broker,
    Namespace,
}

fn entity<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<EntityName, D::Error> {
    let source = String::deserialize(deserializer)?;
    source.parse().map_err(serde::de::Error::custom)
}

#[cfg(test)]
mod tests;
