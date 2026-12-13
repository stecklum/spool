use super::{
    AdminError, Console,
    audit::record,
    login::with_cookie,
    session::{Identity, unix_now},
};
use crate::broker::access::local::LocalError;
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::post,
};
use serde::Deserialize;
pub(super) const ISSUER: &str = "urn:spool:local";
const WRONG_PASSWORD: &str = "The admin password was rejected.";

impl From<LocalError> for AdminError {
    fn from(error: LocalError) -> Self {
        match error {
            LocalError::Busy => Self::Busy,
            LocalError::Invalid(message) => Self::Invalid(message),
            LocalError::Unauthorized => Self::Unauthorized,
            LocalError::Unavailable => Self::Unavailable,
            LocalError::Storage(error) => error.into(),
        }
    }
}

fn identity(generation: i64) -> Identity {
    Identity {
        issuer: ISSUER.to_owned(),
        subject: "admin".to_owned(),
        authenticated_at: Some(unix_now()),
        local_generation: Some(generation),
    }
}

pub(super) fn routes() -> Router<Console> {
    Router::new()
        .route("/session/local/setup", post(setup))
        .route("/session/local/login", post(login))
        .route("/session/local/reauthenticate", post(reauthenticate))
        .layer(DefaultBodyLimit::max(2048))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Setup {
    code: String,
    password: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Login {
    password: String,
}

async fn setup(
    State(state): State<Console>,
    headers: HeaderMap,
    Json(input): Json<Setup>,
) -> Result<Response, AdminError> {
    state.validate_origin(&headers)?;
    let local = state.shared.local.as_ref().ok_or(AdminError::Missing)?;
    let generation = local
        .save(&state.shared.store, input.code, input.password)
        .await?;
    sign_in(&state, &headers, identity(generation))
}

async fn login(
    State(state): State<Console>,
    headers: HeaderMap,
    Json(input): Json<Login>,
) -> Result<Response, AdminError> {
    state.validate_origin(&headers)?;
    let local = state.shared.local.as_ref().ok_or(AdminError::Missing)?;
    match local.authenticate(input.password).await {
        Ok(generation) => {
            let identity = identity(generation);
            record(&state, &identity, "login", "local".to_owned()).await?;
            sign_in(&state, &headers, identity)
        }
        Err(LocalError::Unauthorized) => Ok((
            StatusCode::UNAUTHORIZED,
            Json(serde_json::json!({"code": "unauthorized", "message": WRONG_PASSWORD})),
        )
            .into_response()),
        Err(error) => Err(error.into()),
    }
}

async fn reauthenticate(
    State(state): State<Console>,
    headers: HeaderMap,
    Json(input): Json<Login>,
) -> Result<Response, AdminError> {
    state.identify(&headers, true, true)?;
    login(State(state), headers, Json(input)).await
}

fn sign_in(
    state: &Console,
    headers: &HeaderMap,
    identity: Identity,
) -> Result<Response, AdminError> {
    let policy = state
        .shared
        .target
        .as_ref()
        .map(|access| access.snapshot().revision);
    let cookie = state.shared.sessions.replace_session(
        identity,
        false,
        state.origin().scheme() == "https",
        policy,
        headers,
    )?;
    with_cookie(StatusCode::NO_CONTENT, &cookie)
}
