use std::{
    collections::{HashMap, HashSet},
    fmt,
    fs::File,
    hash::Hash,
    io::Read,
    path::Path,
    sync::Arc,
};

use serde::Deserialize;
use sha2::{Digest, Sha256};

use crate::broker::{
    delivery::DeliveryTarget,
    message::{EntityName, PublishTarget},
};

use super::{ApiKeyIdentity, OAuth2Identity, Principal};

#[cfg(test)]
mod tests;

const MAX_CONFIG_BYTES: usize = 128 * 1024;
const MAX_APPLICATIONS: usize = 256;
const MAX_PERMISSIONS: usize = 64;
pub(in crate::broker) const INTERNAL_WEBHOOK_APPLICATION_PREFIX: &str = "spool-internal-webhook-";

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct ApplicationIdentity {
    namespace: EntityName,
    application: EntityName,
}

impl ApplicationIdentity {
    pub(crate) fn application(&self) -> &EntityName {
        &self.application
    }
    pub(crate) fn namespace(&self) -> &EntityName {
        &self.namespace
    }
}

impl Principal {
    pub(crate) fn application_identity(&self) -> Option<ApplicationIdentity> {
        let (namespace, application) = match self {
            Self::Bootstrap => return None,
            Self::ApiKey(ApiKeyIdentity {
                namespace,
                application,
                ..
            })
            | Self::OAuth2(OAuth2Identity {
                namespace,
                application,
                ..
            }) => (namespace, application),
        };
        Some(ApplicationIdentity {
            namespace: namespace.clone(),
            application: application.clone(),
        })
    }
}

pub(crate) struct ApplicationPermissions {
    pub(in crate::broker) publish: HashSet<PublishTarget>,
    pub(in crate::broker) consume: HashSet<DeliveryTarget>,
}

#[derive(Clone)]
pub(crate) enum ConsumerAccess {
    Trusted,
    Application {
        identity: ApplicationIdentity,
        permissions: Arc<ApplicationPermissions>,
    },
}

impl ConsumerAccess {
    pub(in crate::broker) fn for_webhook(namespace: &EntityName, target: &DeliveryTarget) -> Self {
        let reference = match target {
            DeliveryTarget::Queue(queue) => format!("queue:{}", queue.as_str()),
            DeliveryTarget::Subscription {
                topic,
                subscription,
            } => format!("subscription:{}/{}", topic.as_str(), subscription.as_str()),
        };
        let source = format!("{}:{reference}", namespace.as_str());
        let digest = Sha256::digest(source.as_bytes());
        // The reserved prefix and 160-bit digest fit the 64-byte application name column.
        let application = format!(
            "{INTERNAL_WEBHOOK_APPLICATION_PREFIX}{}",
            hex::encode(&digest[..20])
        )
        .parse()
        .expect("internal webhook owner matches the entity name format");
        Self::Application {
            identity: ApplicationIdentity {
                namespace: namespace.clone(),
                application,
            },
            permissions: Arc::new(ApplicationPermissions {
                publish: HashSet::new(),
                consume: HashSet::from([target.clone()]),
            }),
        }
    }

    pub(crate) fn authorize(
        &self,
        namespace: &EntityName,
        target: &DeliveryTarget,
    ) -> Result<(), AuthorizationError> {
        match self {
            Self::Trusted => Ok(()),
            Self::Application {
                identity,
                permissions,
            } if identity.namespace() == namespace && permissions.consume.contains(target) => {
                Ok(())
            }
            Self::Application { .. } => Err(AuthorizationError),
        }
    }

    pub(crate) fn lease_owner(&self) -> Option<&str> {
        match self {
            Self::Trusted => None,
            Self::Application { identity, .. } => Some(identity.application().as_str()),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct AuthorizationError;

impl fmt::Display for AuthorizationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the authenticated principal cannot access this resource")
    }
}

impl std::error::Error for AuthorizationError {}

#[derive(Default)]
pub(crate) struct AuthorizationPolicy {
    applications: HashMap<ApplicationIdentity, Arc<ApplicationPermissions>>,
}

impl AuthorizationPolicy {
    pub(crate) fn load(path: &Path) -> Result<Self, &'static str> {
        if path.as_os_str().is_empty() {
            return Err("authorization configuration path must not be empty");
        }
        let mut contents = Vec::new();
        File::open(path)
            .map_err(|_| "could not open authorization configuration file")?
            .take(MAX_CONFIG_BYTES as u64 + 1)
            .read_to_end(&mut contents)
            .map_err(|_| "could not read authorization configuration file")?;
        Self::parse(&contents)
    }

    pub(crate) fn parse(contents: &[u8]) -> Result<Self, &'static str> {
        if contents.len() > MAX_CONFIG_BYTES {
            return Err("authorization configuration exceeds 128 KiB");
        }
        let contents = std::str::from_utf8(contents)
            .map_err(|_| "authorization configuration must be UTF-8")?;
        let config: RawConfig =
            toml::from_str(contents).map_err(|_| "invalid authorization TOML configuration")?;
        Self::from_applications(config.applications)
    }

    pub(in crate::broker) fn from_applications(
        entries: Vec<RawApplication>,
    ) -> Result<Self, &'static str> {
        if entries.len() > MAX_APPLICATIONS {
            return Err("authorization configuration has more than 256 applications");
        }

        let mut applications = HashMap::new();
        for entry in entries {
            let identity = ApplicationIdentity {
                namespace: entry
                    .namespace
                    .parse()
                    .map_err(|_| "invalid authorization namespace")?,
                application: entry
                    .application
                    .parse()
                    .map_err(|_| "invalid authorization application")?,
            };
            let permissions = ApplicationPermissions {
                publish: parse_permissions(
                    &entry.publish,
                    parse_publish_target,
                    "invalid publish target",
                )?,
                consume: parse_permissions(
                    &entry.consume,
                    DeliveryTarget::parse_reference,
                    "invalid consume target",
                )?,
            };
            if applications
                .insert(identity, Arc::new(permissions))
                .is_some()
            {
                return Err("duplicate authorization application");
            }
        }
        Ok(Self { applications })
    }

    pub(in crate::broker) fn grants(
        &self,
    ) -> impl Iterator<Item = (&ApplicationIdentity, &ApplicationPermissions)> {
        self.applications
            .iter()
            .map(|(identity, grants)| (identity, grants.as_ref()))
    }

    pub(crate) fn namespaces(&self) -> impl Iterator<Item = &EntityName> {
        self.applications.keys().map(|identity| &identity.namespace)
    }

    pub(crate) fn authorize_publish(
        &self,
        principal: &Principal,
        namespace: &EntityName,
        target: &PublishTarget,
    ) -> Result<(), AuthorizationError> {
        if matches!(principal, Principal::Bootstrap)
            || self
                .permissions_for(principal, namespace)
                .is_some_and(|permissions| permissions.publish.contains(target))
        {
            Ok(())
        } else {
            Err(AuthorizationError)
        }
    }

    pub(in crate::broker) fn contains_application(
        &self,
        namespace: &EntityName,
        application: &EntityName,
    ) -> bool {
        self.applications.contains_key(&ApplicationIdentity {
            namespace: namespace.clone(),
            application: application.clone(),
        })
    }

    pub(crate) fn identities(&self) -> impl Iterator<Item = &ApplicationIdentity> {
        self.applications.keys()
    }

    pub(crate) fn consumer_access(
        &self,
        principal: &Principal,
        namespace: &EntityName,
    ) -> Result<ConsumerAccess, AuthorizationError> {
        if matches!(principal, Principal::Bootstrap) {
            return Ok(ConsumerAccess::Trusted);
        }
        let identity = principal.application_identity().ok_or(AuthorizationError)?;
        let permissions = self
            .applications
            .get(&identity)
            .filter(|permissions| {
                identity.namespace() == namespace && !permissions.consume.is_empty()
            })
            .ok_or(AuthorizationError)?;
        Ok(ConsumerAccess::Application {
            identity,
            permissions: Arc::clone(permissions),
        })
    }

    #[cfg(test)]
    fn authorize_consume(
        &self,
        principal: &Principal,
        namespace: &EntityName,
        target: &DeliveryTarget,
    ) -> Result<(), AuthorizationError> {
        self.consumer_access(principal, namespace)?
            .authorize(namespace, target)
    }

    fn permissions_for(
        &self,
        principal: &Principal,
        namespace: &EntityName,
    ) -> Option<&ApplicationPermissions> {
        let identity = principal.application_identity()?;
        if &identity.namespace != namespace {
            return None;
        }
        self.applications.get(&identity).map(Arc::as_ref)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawConfig {
    #[serde(default)]
    applications: Vec<RawApplication>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::broker) struct RawApplication {
    namespace: String,
    application: String,
    #[serde(default)]
    publish: Vec<String>,
    #[serde(default)]
    consume: Vec<String>,
}

fn parse_publish_target(value: &str) -> Option<PublishTarget> {
    let (kind, name) = value.split_once(':')?;
    let name = name.parse().ok()?;
    match kind {
        "queue" => Some(PublishTarget::Queue(name)),
        "topic" => Some(PublishTarget::Topic(name)),
        _ => None,
    }
}

fn parse_permissions<T: Eq + Hash>(
    values: &[String],
    parse_target: impl Fn(&str) -> Option<T>,
    invalid_target: &'static str,
) -> Result<HashSet<T>, &'static str> {
    if values.len() > MAX_PERMISSIONS {
        return Err("authorization application has more than 64 targets for an operation");
    }
    let mut targets = HashSet::new();
    for value in values {
        if !targets.insert(parse_target(value).ok_or(invalid_target)?) {
            return Err("duplicate authorization permission");
        }
    }
    Ok(targets)
}
