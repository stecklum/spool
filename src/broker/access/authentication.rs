//! Credential verification shared by the data listeners. Each adapter maps failures
//! to its own protocol and applies its own admission limits.
use std::{
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use super::{Access, DataConfig, OAuthProfile, Snapshot};
use crate::broker::{
    security::{
        ApiKey, ApiKeyId, OAuth2Identity, Principal,
        oauth2::{AccessTokenVerifier, OAuth2Error, VerifiedAccessToken},
    },
    store::{AccessGuard, StoreError, actor::MessageStoreHandle},
};

#[derive(Debug)]
pub(in crate::broker) enum AuthenticationError {
    Unauthorized,
    Forbidden,
    InvalidAccessToken,
    IdentityProviderUnavailable,
    Storage(StoreError),
}

#[derive(Clone)]
pub(in crate::broker) struct DataAccess {
    access: Access,
    verifier: Option<Arc<AccessTokenVerifier>>,
    keys_enabled: bool,
}

pub(in crate::broker) struct DataIdentity {
    pub principal: Principal,
    pub expires_at: SystemTime,
    key_id: Option<ApiKeyId>,
}

impl DataAccess {
    pub(in crate::broker) fn access(&self) -> &Access {
        &self.access
    }

    pub(in crate::broker) fn new(access: Access, config: &DataConfig) -> Result<Self, OAuth2Error> {
        Ok(Self {
            access,
            verifier: config.oauth2.as_ref().map(verifier).transpose()?,
            keys_enabled: config.api_keys.enabled,
        })
    }

    pub(in crate::broker) fn guard(
        &self,
        snapshot: Arc<Snapshot>,
        identity: &DataIdentity,
    ) -> AccessGuard {
        AccessGuard::new(
            self.access.subscribe(),
            snapshot,
            identity.key_id,
            Some(identity.expires_at),
        )
    }

    pub(in crate::broker) async fn authenticate(
        &self,
        store: &MessageStoreHandle,
        snapshot: &Snapshot,
        wire: &str,
    ) -> Result<DataIdentity, AuthenticationError> {
        let (principal, key_id, expiry) = if wire.starts_with("spool_k") && self.keys_enabled {
            let key = ApiKey::try_from_wire(wire).map_err(|_| AuthenticationError::Unauthorized)?;
            let identity = store
                .authenticate_api_key(key.id(), key.digest())
                .await
                .map_err(AuthenticationError::Storage)?
                .ok_or(AuthenticationError::Unauthorized)?;
            let expiry = identity
                .expires_at
                .filter(|expires| *expires > SystemTime::now())
                .ok_or(AuthenticationError::Unauthorized)?;
            let key_id = identity.key_id;
            let span = tracing::Span::current();
            span.record("auth_method", "api_key");
            span.record("credential_id", key_id.to_wire_string());
            (Principal::ApiKey(identity), Some(key_id), expiry)
        } else {
            let verifier = self
                .verifier
                .as_ref()
                .ok_or(AuthenticationError::Unauthorized)?;
            let token = verify_jwt(verifier, wire).await?;
            if snapshot.key_is_blocked(&token.issuer, &token.key_id) {
                return Err(AuthenticationError::InvalidAccessToken);
            }
            let (namespace, application) = snapshot
                .data_identity(&token.issuer, &token.subject, &token.client_id)
                .ok_or(AuthenticationError::Forbidden)?;
            let expires_at = token_expiry(token.expires_at_unix_secs)?;
            tracing::Span::current().record("auth_method", "oauth2");
            (
                Principal::OAuth2(OAuth2Identity {
                    issuer: token.issuer,
                    subject: token.subject,
                    client_id: token.client_id,
                    namespace: namespace.clone(),
                    application: application.clone(),
                }),
                None,
                expires_at,
            )
        };
        Ok(DataIdentity {
            principal,
            expires_at: expiry,
            key_id,
        })
    }
}

pub(in crate::broker) fn verifier(
    profile: &OAuthProfile,
) -> Result<Arc<AccessTokenVerifier>, OAuth2Error> {
    AccessTokenVerifier::new(
        profile.issuer.clone(),
        profile.audience.clone(),
        profile.jwks_url.clone(),
        profile.max_token_ttl,
    )
    .map(Arc::new)
}

pub(in crate::broker) fn token_expiry(seconds: u64) -> Result<SystemTime, AuthenticationError> {
    UNIX_EPOCH
        .checked_add(Duration::from_secs(seconds))
        .ok_or(AuthenticationError::InvalidAccessToken)
}

pub(in crate::broker) async fn verify_jwt(
    verifier: &AccessTokenVerifier,
    wire: &str,
) -> Result<VerifiedAccessToken, AuthenticationError> {
    if wire.splitn(4, '.').count() != 3 {
        return Err(AuthenticationError::Unauthorized);
    }
    verifier
        .authenticate(wire)
        .await
        .map_err(|error| match error {
            OAuth2Error::InvalidToken => AuthenticationError::InvalidAccessToken,
            OAuth2Error::UnmappedIdentity => AuthenticationError::Forbidden,
            OAuth2Error::KeysUnavailable => AuthenticationError::IdentityProviderUnavailable,
        })
}
