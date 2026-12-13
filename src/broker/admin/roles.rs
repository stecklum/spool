use super::audit::make_audit;
use super::session::{self, Role, valid_subject};
use super::{AdminError, Console};
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::get;
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{Value, json};

pub(super) fn routes() -> Router<Console> {
    Router::new().route("/roles", get(roles).put(set_role))
}

async fn roles(
    State(state): State<Console>,
    headers: HeaderMap,
) -> Result<Json<Value>, AdminError> {
    state.authorize(&headers, Role::Admin, false, true)?;
    let mut items = if let Some(target) = &state.shared.target {
        target
            .snapshot()
            .all_console_grants()
            .map(|(issuer, subject, grant)| {
                json!({"issuer":issuer,"subject":subject,"role":Role::from(grant.role),
                    "namespace":grant.namespace.as_ref().map(|namespace| namespace.as_str())})
            })
            .collect::<Vec<_>>()
    } else {
        state
            .shared
            .roles
            .read()
            .map_err(|_| AdminError::Unavailable)?
            .iter()
            .map(|((issuer, subject), role)| json!({"issuer":issuer,"subject":subject,"role":role}))
            .collect::<Vec<_>>()
    };
    items.sort_by(|first, last| first["subject"].as_str().cmp(&last["subject"].as_str()));
    Ok(Json(
        json!({"items":items,"issuer":state.shared.settings.oidc.as_ref().map(session::Oidc::issuer)}),
    ))
}

#[derive(Deserialize)]
struct RoleInput {
    subject: String,
    role: Option<Role>,
}

async fn set_role(
    State(state): State<Console>,
    headers: HeaderMap,
    Json(input): Json<RoleInput>,
) -> Result<StatusCode, AdminError> {
    tokio::spawn(update_role(state, headers, input))
        .await
        .map_err(|_| AdminError::Unavailable)?
}

async fn update_role(
    state: Console,
    headers: HeaderMap,
    input: RoleInput,
) -> Result<StatusCode, AdminError> {
    let _updates = state.shared.role_updates.lock().await;
    let (actor, access_guard) = state.authorize(&headers, Role::Admin, true, true)?;
    if state.shared.target.is_some() {
        return Err(AdminError::Forbidden);
    }
    let issuer = state
        .shared
        .settings
        .oidc
        .as_ref()
        .map(session::Oidc::issuer)
        .ok_or(AdminError::Invalid("Configure an OIDC issuer first."))?
        .to_owned();
    if !valid_subject(&input.subject) {
        return Err(AdminError::Invalid("Invalid OIDC subject."));
    }
    let key = (issuer, input.subject);
    {
        let roles = state
            .shared
            .roles
            .read()
            .map_err(|_| AdminError::Unavailable)?;
        if roles.len() >= 256 && input.role.is_some() && !roles.contains_key(&key) {
            return Err(AdminError::Busy);
        }
        if !state.recovery
            && input.role != Some(Role::Admin)
            && roles.get(&key) == Some(&Role::Admin)
            && roles
                .iter()
                .filter(|((issuer, _), role)| **role == Role::Admin && issuer == &key.0)
                .count()
                == 1
        {
            return Err(AdminError::Conflict(
                "At least one OIDC administrator must remain.",
            ));
        }
    }
    let target = key.clone();
    let audit = make_audit(&actor, "role.change", format!("{} · {}", key.0, key.1));
    let role = input.role;
    state
        .shared
        .store
        .with_access_guard(access_guard)
        .set_role(target, role.map(Role::wire), audit)
        .await?;
    let mut roles = state
        .shared
        .roles
        .write()
        .map_err(|_| AdminError::Unavailable)?;
    if roles.get(&key).copied() != role {
        state.shared.sessions.invalidate(&key.0, &key.1)?;
    }
    if let Some(role) = role {
        roles.insert(key, role);
    } else {
        roles.remove(&key);
    }
    Ok(StatusCode::NO_CONTENT)
}
