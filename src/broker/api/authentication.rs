use std::sync::Arc;

use axum::http::HeaderMap;

use crate::{
    auth::{bearer_token, matches_api_token},
    broker::security::{ApiKey, Principal, oauth2::OAuth2Error},
};

use super::{RequestPolicy, error::ApiError};

#[tracing::instrument(name = "spool.broker.authenticate", skip_all)]
pub(super) async fn authenticate(
    policy: &RequestPolicy,
    headers: &HeaderMap,
) -> Result<Principal, ApiError> {
    let token = bearer_token(headers).ok_or(ApiError::Unauthorized)?;
    if token.len() > 16 * 1024 {
        return Err(ApiError::Unauthorized);
    }
    if token.len() == 64 && token.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return if matches_api_token(token, &policy.token) {
            Ok(Principal::Bootstrap)
        } else {
            Err(ApiError::Unauthorized)
        };
    }

    if token.starts_with("spool_k") {
        let (id, digest, _permit) = {
            let key = ApiKey::try_from_wire(token).map_err(|_| ApiError::Unauthorized)?;
            let permit = Arc::clone(&policy.authentication_slots)
                .try_acquire_owned()
                .map_err(|_| ApiError::AuthenticationCapacityExhausted)?;
            (key.id(), key.digest(), permit)
        };
        return policy
            .store
            .authenticate_api_key(id, digest)
            .await?
            .map(Principal::ApiKey)
            .ok_or(ApiError::Unauthorized);
    }
    if token.splitn(4, '.').count() == 3 {
        let verifier = policy.oauth2.as_ref().ok_or(ApiError::InvalidAccessToken)?;
        let _permit = Arc::clone(&policy.authentication_slots)
            .try_acquire_owned()
            .map_err(|_| ApiError::AuthenticationCapacityExhausted)?;
        return verifier
            .authenticate(token)
            .await
            .map(Principal::OAuth2)
            .map_err(|error| match error {
                OAuth2Error::InvalidToken => ApiError::InvalidAccessToken,
                OAuth2Error::UnmappedIdentity => ApiError::Forbidden,
                OAuth2Error::KeysUnavailable => ApiError::IdentityProviderUnavailable,
            });
    }
    Err(ApiError::Unauthorized)
}
