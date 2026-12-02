use std::sync::Arc;

use axum::http::{HeaderMap, header::AUTHORIZATION};
use subtle::ConstantTimeEq;

use crate::{
    broker::security::{ApiKey, Principal, oauth2::OAuth2Error},
    config::ApiToken,
};

use super::{RequestPolicy, error::ApiError};

#[tracing::instrument(name = "spool.broker.authenticate", skip_all)]
pub(super) async fn authenticate(
    policy: &RequestPolicy,
    headers: &HeaderMap,
    active: Option<&Option<std::sync::Arc<crate::broker::security::oauth2::OAuth2Verifier>>>,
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
        let verifier = active
            .unwrap_or(&policy.oauth2)
            .as_ref()
            .ok_or(ApiError::InvalidAccessToken)?;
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

pub(super) fn bearer_token(headers: &HeaderMap) -> Option<&str> {
    let mut values = headers.get_all(AUTHORIZATION).iter();
    let (scheme, token) = values
        .next()
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split_once(' '))?;
    let token = token.trim_start_matches(' ');
    (values.next().is_none() && scheme.eq_ignore_ascii_case("Bearer") && !token.is_empty())
        .then_some(token)
}

fn matches_api_token(token: &str, expected: &ApiToken) -> bool {
    bool::from(token.as_bytes().ct_eq(expected.as_bytes()))
}
