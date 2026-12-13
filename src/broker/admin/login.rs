use super::audit::record;
use super::session::{self, Identity, Role};
use super::{AdminError, Console, local};
use crate::broker::access::{Access, local::LocalAdmin};
use axum::extract::{Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Redirect, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::json;

pub(super) fn routes(console: &Console) -> Router<Console> {
    let api = Router::new()
        .route("/session", get(me))
        .route("/session/logout", post(logout));
    if console.recovery {
        api.route("/session/bootstrap", post(bootstrap))
    } else if console.shared.local.is_some() {
        api.merge(local::routes())
    } else {
        api.route("/session/login", get(login))
            .route("/session/reauthenticate", get(reauthenticate))
            .route("/session/callback", get(callback))
    }
}

pub(super) fn with_cookie(body: impl IntoResponse, cookie: &str) -> Result<Response, AdminError> {
    let mut response = body.into_response();
    response.headers_mut().append(
        header::SET_COOKIE,
        HeaderValue::from_str(cookie).map_err(|_| AdminError::Unavailable)?,
    );
    Ok(response)
}

async fn me(State(state): State<Console>, headers: HeaderMap) -> Response {
    let signed_in = state.identify(&headers, false, false);
    let response = match signed_in {
        Ok((identity, csrf, grants)) if grants.highest().is_some() => {
            let can_issue_keys = state
                .shared
                .target
                .as_ref()
                .is_none_or(|access| access.api_key_config().enabled);
            let key_ttl_seconds = state
                .shared
                .target
                .as_ref()
                .map(|access| access.api_key_config().max_ttl.as_secs());
            json!({"signedIn":true,"actor":identity.label(),"role":grants.highest(),"csrf":csrf,
                "brokerRole": grants.broker,
                "namespaceRoles": grants.namespaces.into_iter().collect::<std::collections::BTreeMap<_, _>>(),
                "managedPolicy": state.shared.target.is_some(), "local": state.shared.local.is_some(),
                "canIssueKeys": can_issue_keys, "keyTtlSeconds": key_ttl_seconds})
        }
        _ => {
            let (setup_required, reset_pending) = state
                .shared
                .local
                .as_ref()
                .map_or((false, false), LocalAdmin::setup_status);
            json!({"signedIn":false,"oidc":!state.recovery&&state.shared.settings.oidc.is_some(),"recovery":state.recovery,
                "local":state.shared.local.is_some(),"setupRequired":setup_required,"resetPending":reset_pending})
        }
    };
    Json(response).into_response()
}

async fn login(State(state): State<Console>) -> Result<Response, AdminError> {
    let oidc = state
        .shared
        .settings
        .oidc
        .as_ref()
        .ok_or(AdminError::Missing)?;
    let (url, cookie) = state.shared.sessions.start_oidc(oidc, None).await?;
    with_cookie(Redirect::temporary(url.as_str()), &cookie)
}

async fn reauthenticate(
    State(state): State<Console>,
    headers: HeaderMap,
) -> Result<Response, AdminError> {
    let (identity, _, grants) = state.identify(&headers, false, false)?;
    if grants.highest() != Some(Role::Admin) {
        return Err(AdminError::Forbidden);
    }
    let oidc = state
        .shared
        .settings
        .oidc
        .as_ref()
        .ok_or(AdminError::Missing)?;
    let (url, cookie) = state
        .shared
        .sessions
        .start_oidc(oidc, Some(identity))
        .await?;
    with_cookie(Redirect::temporary(url.as_str()), &cookie)
}

async fn callback(
    State(state): State<Console>,
    headers: HeaderMap,
    Query(query): Query<session::Callback>,
) -> Response {
    match complete_oidc(&state, &headers, query).await {
        Ok(response) => response,
        Err(AdminError::Reauthenticate) => Redirect::to("/admin/?auth=assurance").into_response(),
        Err(_) => Redirect::to("/admin/?auth=failed").into_response(),
    }
}

async fn complete_oidc(
    state: &Console,
    headers: &HeaderMap,
    query: session::Callback,
) -> Result<Response, AdminError> {
    let oidc = state
        .shared
        .settings
        .oidc
        .as_ref()
        .ok_or(AdminError::Missing)?;
    let (identity, reauthenticated) = state
        .shared
        .sessions
        .finish_oidc(oidc, headers, query)
        .await?;
    let policy = state.shared.target.as_ref().map(Access::snapshot);
    if state
        .grants(&identity, policy.as_deref())?
        .highest()
        .is_none()
    {
        return Err(AdminError::Forbidden);
    }
    record(state, &identity, "login", "oidc".to_owned()).await?;
    if let Some((access, policy)) = state.shared.target.as_ref().zip(policy.as_ref())
        && access.snapshot().revision != policy.revision
    {
        return Err(AdminError::Unauthorized);
    }
    let cookie = state.shared.sessions.replace_session(
        identity,
        false,
        true,
        policy.as_ref().map(|policy| policy.revision),
        headers,
    )?;
    let destination = if reauthenticated {
        "/admin/?auth=renewed"
    } else {
        "/admin/"
    };
    with_cookie(Redirect::to(destination), &cookie)
}

#[derive(Deserialize)]
struct Bootstrap {
    token: String,
}

async fn bootstrap(
    State(state): State<Console>,
    headers: HeaderMap,
    Json(input): Json<Bootstrap>,
) -> Result<Response, AdminError> {
    state.validate_origin(&headers)?;
    let cookie = state.shared.sessions.bootstrap(
        &input.token,
        state.shared.bootstrap.as_ref().ok_or(AdminError::Missing)?,
        state.origin().scheme() == "https",
    )?;
    record(
        &state,
        &Identity {
            issuer: String::new(),
            subject: "bootstrap".into(),
            authenticated_at: None,
            local_generation: None,
        },
        "login",
        "recovery".to_owned(),
    )
    .await?;
    with_cookie(StatusCode::NO_CONTENT, &cookie)
}

async fn logout(State(state): State<Console>, headers: HeaderMap) -> Result<Response, AdminError> {
    state.identify(&headers, true, false)?;
    let cookie = state.shared.sessions.logout(
        &headers,
        state.recovery,
        state.origin().scheme() == "https",
    )?;
    with_cookie(StatusCode::NO_CONTENT, &cookie)
}
