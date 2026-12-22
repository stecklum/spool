use super::session::{self, Identity, Role};
use super::{AdminError, Console, local};
use crate::broker::access::{Access, ConsoleRole};
use crate::broker::scope::NamespaceAccess;
use crate::broker::store::AccessGuard;
use axum::http::{HeaderMap, header};
use subtle::ConstantTimeEq;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) enum PrivilegedAuthentication {
    #[default]
    StepUp,
    Session,
}

impl PrivilegedAuthentication {
    pub(super) fn from_env() -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        match std::env::var("SPOOL_ADMIN_PRIVILEGED_AUTH") {
            Ok(value) => Self::parse(&value).map_err(Into::into),
            Err(std::env::VarError::NotPresent) => Ok(Self::default()),
            Err(error) => Err(format!("SPOOL_ADMIN_PRIVILEGED_AUTH: {error}").into()),
        }
    }

    fn parse(value: &str) -> Result<Self, &'static str> {
        match value {
            "step-up" => Ok(Self::StepUp),
            "session" => Ok(Self::Session),
            _ => Err("SPOOL_ADMIN_PRIVILEGED_AUTH must be step-up or session"),
        }
    }
}

pub(super) struct Grants {
    pub(super) broker: Option<Role>,
    pub(super) namespaces: Vec<(String, Role)>,
    pub(super) access_guard: Option<AccessGuard>,
}

impl Grants {
    fn broker(role: Role) -> Self {
        Self {
            broker: Some(role),
            namespaces: Vec::new(),
            access_guard: None,
        }
    }

    pub(super) fn highest(&self) -> Option<Role> {
        self.broker
            .into_iter()
            .chain(self.namespaces.iter().map(|(_, role)| *role))
            .max()
    }

    pub(super) fn require(
        &self,
        minimum: Role,
        namespace: Option<&str>,
    ) -> Result<Role, AdminError> {
        self.broker
            .into_iter()
            .chain(
                self.namespaces
                    .iter()
                    .filter_map(|(name, role)| (namespace == Some(name.as_str())).then_some(*role)),
            )
            .max()
            .filter(|role| *role >= minimum)
            .ok_or(AdminError::Forbidden)
    }

    pub(super) fn allowed_namespaces(&self, minimum: Role) -> Result<NamespaceAccess, AdminError> {
        if self.broker.is_some_and(|role| role >= minimum) {
            return Ok(NamespaceAccess::All);
        }
        let allowed = self
            .namespaces
            .iter()
            .filter(|(_, role)| *role >= minimum)
            .map(|(name, _)| name.clone())
            .collect::<Vec<_>>();
        if allowed.is_empty() {
            return Err(AdminError::Forbidden);
        }
        Ok(NamespaceAccess::Only(allowed))
    }
}

impl From<ConsoleRole> for Role {
    fn from(role: ConsoleRole) -> Self {
        match role {
            ConsoleRole::Viewer => Self::Viewer,
            ConsoleRole::Operator => Self::Operator,
            ConsoleRole::Admin => Self::Admin,
        }
    }
}

impl Console {
    pub(super) fn origin(&self) -> &reqwest::Url {
        if self.recovery {
            &self
                .shared
                .settings
                .recovery
                .as_ref()
                .expect("recovery origin")
                .1
        } else {
            &self.shared.settings.origin
        }
    }

    pub(super) fn validate_origin(&self, headers: &HeaderMap) -> Result<(), AdminError> {
        let actual = headers
            .get(header::ORIGIN)
            .and_then(|value| value.to_str().ok());
        if actual != Some(self.origin().origin().ascii_serialization().as_str()) {
            return Err(AdminError::InvalidOrigin);
        }
        Ok(())
    }

    pub(super) fn grants(
        &self,
        identity: &Identity,
        policy: Option<&crate::broker::access::Snapshot>,
    ) -> Result<Grants, AdminError> {
        if identity.issuer.is_empty() && self.recovery {
            return Ok(Grants::broker(Role::Admin));
        }
        if let Some(local) = &self.shared.local {
            return if identity.issuer == local::ISSUER
                && local.authorizes(identity.local_generation)
            {
                Ok(Grants::broker(Role::Admin))
            } else {
                Err(AdminError::Unauthorized)
            };
        }
        if let Some(policy) = policy {
            let grants = policy
                .console_grants(&identity.issuer, &identity.subject)
                .ok_or(AdminError::Forbidden)?;
            let mut broker = None;
            let mut namespaces = Vec::new();
            for grant in grants {
                let role = Role::from(grant.role);
                if let Some(namespace) = &grant.namespace {
                    namespaces.push((namespace.as_str().to_owned(), role));
                } else {
                    broker = Some(role);
                }
            }
            return Ok(Grants {
                broker,
                namespaces,
                access_guard: None,
            });
        }
        self.shared
            .roles
            .read()
            .map_err(|_| AdminError::Unavailable)?
            .get(&(identity.issuer.clone(), identity.subject.clone()))
            .copied()
            .map(Grants::broker)
            .ok_or(AdminError::Forbidden)
    }

    pub(super) fn authorize(
        &self,
        headers: &HeaderMap,
        minimum: Role,
        write: bool,
        touch: bool,
    ) -> Result<(Identity, Option<AccessGuard>), AdminError> {
        self.authorize_namespace(headers, minimum, None, write, touch)
    }

    pub(super) fn authorize_namespace(
        &self,
        headers: &HeaderMap,
        minimum: Role,
        namespace: Option<&str>,
        write: bool,
        touch: bool,
    ) -> Result<(Identity, Option<AccessGuard>), AdminError> {
        let (identity, _, grants) = self.identify(headers, write, touch)?;
        grants.require(minimum, namespace)?;
        Ok((identity, grants.access_guard))
    }

    pub(super) fn identify(
        &self,
        headers: &HeaderMap,
        write: bool,
        touch: bool,
    ) -> Result<(Identity, String, Grants), AdminError> {
        if self.shared.shutdown.is_cancelled() {
            return Err(AdminError::Unavailable);
        }
        let policy = self.shared.target.as_ref().map(Access::snapshot);
        let (identity, csrf) = self.shared.sessions.get(
            headers,
            self.recovery,
            touch,
            policy.as_ref().map(|policy| policy.revision),
        )?;
        let mut grants = self.grants(&identity, policy.as_deref())?;
        if write {
            self.validate_origin(headers)?;
            let supplied = headers
                .get("x-csrf-token")
                .and_then(|value| value.to_str().ok())
                .unwrap_or("");
            if !bool::from(supplied.as_bytes().ct_eq(csrf.as_bytes())) {
                return Err(AdminError::InvalidCsrf);
            }
            if let Some((access, snapshot)) = self.shared.target.as_ref().zip(policy) {
                grants.access_guard =
                    Some(AccessGuard::new(access.subscribe(), snapshot, None, None));
            }
        }
        Ok((identity, csrf, grants))
    }

    pub(super) fn authorize_privileged_admin(
        &self,
        headers: &HeaderMap,
        namespace: Option<&str>,
    ) -> Result<(Identity, Option<AccessGuard>), AdminError> {
        let authorized = self.authorize_namespace(headers, Role::Admin, namespace, true, true)?;
        if self.recovery || self.shared.settings.privileged_auth == PrivilegedAuthentication::StepUp
        {
            self.require_recent(&authorized.0)?;
        }
        Ok(authorized)
    }

    fn require_recent(&self, identity: &Identity) -> Result<(), AdminError> {
        if self.shared.local.is_some()
            && !identity
                .authenticated_at
                .is_some_and(|when| session::unix_now().saturating_sub(when) < 300)
        {
            return Err(AdminError::Reauthenticate);
        }
        if self
            .shared
            .settings
            .oidc
            .as_ref()
            .is_some_and(|oidc| !oidc.has_recent_authentication(identity))
        {
            return Err(AdminError::Reauthenticate);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn privileged_auth_policy_defaults_to_step_up_and_rejects_unknown_values() {
        assert_eq!(
            PrivilegedAuthentication::default(),
            PrivilegedAuthentication::StepUp
        );
        assert_eq!(
            PrivilegedAuthentication::parse("step-up"),
            Ok(PrivilegedAuthentication::StepUp)
        );
        assert_eq!(
            PrivilegedAuthentication::parse("session"),
            Ok(PrivilegedAuthentication::Session)
        );
        for value in ["", "false", "0", "SESSION"] {
            assert!(PrivilegedAuthentication::parse(value).is_err());
        }
    }
}
