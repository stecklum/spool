use std::time::UNIX_EPOCH;

use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    routing::{get, post},
};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::broker::security::ApiKeyId;

use super::{
    AdminError, Console,
    inspect::keys::{self, KeyMode, KeyPage},
    make_audit,
    session::Role,
    valid_name,
};

pub(super) fn routes() -> Router<Console> {
    Router::new()
        .route("/keys", get(list).post(issue_key))
        .route("/keys/{id}/revoke", post(revoke_key))
}

#[derive(Deserialize)]
struct KeyList {
    namespace: String,
    after: Option<String>,
}

async fn list(
    State(state): State<Console>,
    headers: HeaderMap,
    Query(query): Query<KeyList>,
) -> Result<Json<KeyPage>, AdminError> {
    state.authorize_namespace(&headers, Role::Admin, Some(&query.namespace), false, true)?;
    if !valid_name(&query.namespace)
        || query
            .after
            .as_ref()
            .is_some_and(|id| ApiKeyId::try_from_wire(id).is_err())
    {
        return Err(AdminError::Invalid("Invalid API key query."));
    }
    let (policy, mode) = match &state.shared.target {
        Some(access) => (
            access.snapshot().authorization.clone(),
            if access.api_key_config().enabled {
                KeyMode::ExpiringOnly
            } else {
                KeyMode::Disabled
            },
        ),
        None => (
            state.shared.config.active.borrow().authorization.clone(),
            KeyMode::AnyLifetime,
        ),
    };
    let page = state
        .shared
        .reader
        .read(move |db| keys::read(db, &query.namespace, query.after.as_deref(), &policy, mode))
        .await?;
    Ok(Json(page))
}

#[derive(Deserialize)]
struct KeyIssue {
    namespace: String,
    application: String,
}
async fn issue_key(
    State(state): State<Console>,
    headers: HeaderMap,
    Json(input): Json<KeyIssue>,
) -> Result<Json<Value>, AdminError> {
    let (actor, access_guard) =
        state.authorize_namespace(&headers, Role::Admin, Some(&input.namespace), true, true)?;
    state.require_recent(&actor)?;
    let namespace = input
        .namespace
        .parse()
        .map_err(|_| AdminError::Invalid("Invalid namespace."))?;
    let application = input
        .application
        .parse()
        .map_err(|_| AdminError::Invalid("Invalid application."))?;
    let audit = make_audit(
        &actor,
        "key.issue",
        format!("{}/{}", input.namespace, input.application),
    );
    let issued = if let Some(target) = &state.shared.target {
        let keys = target.api_key_config();
        if !keys.enabled {
            return Err(AdminError::Forbidden);
        }
        let target = target.clone();
        let ttl = keys.max_ttl;
        state
            .shared
            .store
            .with_access_guard(access_guard)
            .administer(move |store| {
                if !target
                    .snapshot()
                    .authorization
                    .identities()
                    .any(|identity| {
                        identity.namespace() == &namespace && identity.application() == &application
                    })
                {
                    return Ok((None, false));
                }
                store
                    .issue_api_key(&namespace, application, ttl, &audit)
                    .map(|key| (Some(key), false))
            })
            .await?
            .ok_or(AdminError::Invalid("The application has no active policy."))?
    } else {
        state
            .shared
            .store
            .with_access_guard(access_guard)
            .administer(move |store| {
                store
                    .create_api_key_audited(&namespace, application, Some(&audit))
                    .map(|key| (key, false))
            })
            .await?
    };
    Ok(Json(
        json!({"keyId":issued.info.id.to_wire_string(),"apiKey":issued.credential.to_wire_string(),
            "expiresAtMs": issued.info.expires_at.and_then(|time| time.duration_since(UNIX_EPOCH).ok())
                .and_then(|duration| i64::try_from(duration.as_millis()).ok())}),
    ))
}
async fn revoke_key(
    State(state): State<Console>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(query): Query<KeyList>,
) -> Result<StatusCode, AdminError> {
    let (actor, access_guard) =
        state.authorize_namespace(&headers, Role::Admin, Some(&query.namespace), true, true)?;
    state.require_recent(&actor)?;
    let namespace = query
        .namespace
        .parse()
        .map_err(|_| AdminError::Invalid("Invalid namespace."))?;
    let key = ApiKeyId::try_from_wire(&id).map_err(|_| AdminError::Invalid("Invalid key ID."))?;
    let audit = make_audit(&actor, "key.revoke", format!("{}/{id}", query.namespace));
    state
        .shared
        .store
        .with_access_guard(access_guard)
        .revoke_api_key_audited(namespace, key, audit)
        .await?;
    Ok(StatusCode::NO_CONTENT)
}
