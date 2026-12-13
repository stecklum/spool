use super::audit::make_audit;
use super::session::Role;
use super::{AdminError, Console};
use crate::broker::configuration::{self, Document};
use crate::broker::store::inspect::administration::ConfigHistory;
use crate::broker::{limits, message::MAX_PAYLOAD_BYTES, retry::ATTEMPT_LIMIT};
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{Value, json};

pub(super) fn routes() -> Router<Console> {
    Router::new()
        .route("/configuration", get(config_get).put(config_apply))
        .route("/configuration/validate", post(config_validate))
        .route("/configuration/revisions", get(config_history))
        .route(
            "/configuration/revisions/{id}/restore",
            post(config_restore),
        )
}

async fn config_get(
    State(state): State<Console>,
    headers: HeaderMap,
) -> Result<Json<Value>, AdminError> {
    state.authorize(&headers, Role::Admin, false, true)?;
    let config = state.shared.config.revision().await;
    Ok(Json(json!({
        "configuration": config,
        "deployment": state.shared.deployment,
        "monitoringFile": state.shared.config.monitoring_file(),
        "limits": {
            "leaseSeconds": limits::LEASE_DURATION_MS / 1000,
            "maxAttempts": ATTEMPT_LIMIT,
            "brokerRequestsPerSecond": limits::BROKER_REQUESTS_PER_SECOND,
            "applicationRequestsPerSecond": limits::APPLICATION_REQUESTS_PER_SECOND,
            "httpBatchSize": limits::HTTP_BATCH_SIZE,
            "payloadBytes": MAX_PAYLOAD_BYTES,
        }
    })))
}

async fn config_validate(
    State(state): State<Console>,
    headers: HeaderMap,
    Json(document): Json<Document>,
) -> Result<StatusCode, AdminError> {
    state.authorize(&headers, Role::Admin, true, true)?;
    state.shared.config.validate(&document).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
struct RevisionInput {
    revision: i64,
    document: Document,
}

async fn config_apply(
    State(state): State<Console>,
    headers: HeaderMap,
    Json(input): Json<RevisionInput>,
) -> Result<Json<configuration::Revision>, AdminError> {
    let (actor, access_guard) = state.authorize(&headers, Role::Admin, true, true)?;
    state.require_recent(&actor)?;
    let audit = make_audit(&actor, "configuration.apply", input.revision.to_string());
    Ok(Json(
        state
            .shared
            .config
            .apply(input.revision, input.document, audit, access_guard)
            .await?,
    ))
}

async fn config_history(
    State(state): State<Console>,
    headers: HeaderMap,
) -> Result<Json<ConfigHistory>, AdminError> {
    state.authorize(&headers, Role::Admin, false, true)?;
    Ok(Json(state.shared.reader.config_history().await?))
}

#[derive(Deserialize)]
struct RestoreInput {
    revision: i64,
}

async fn config_restore(
    State(state): State<Console>,
    headers: HeaderMap,
    Path(id): Path<i64>,
    Json(input): Json<RestoreInput>,
) -> Result<Json<configuration::Revision>, AdminError> {
    let (actor, access_guard) = state.authorize(&headers, Role::Admin, true, true)?;
    state.require_recent(&actor)?;
    let document = state
        .shared
        .reader
        .config_document(id)
        .await?
        .ok_or(AdminError::Missing)?;
    let document = serde_json::from_str(&document).map_err(|_| AdminError::Unavailable)?;
    let audit = make_audit(&actor, "configuration.restore", id.to_string());
    Ok(Json(
        state
            .shared
            .config
            .apply(input.revision, document, audit, access_guard)
            .await?,
    ))
}
