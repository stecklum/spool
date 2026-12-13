use super::audit::record;
use super::session::Role;
use super::{AdminError, Console};
use crate::broker::scope::messages::MessageQuery;
use crate::broker::store::inspect;
use axum::extract::{Path, Query, State};
use axum::http::HeaderMap;
use axum::routing::get;
use axum::{Json, Router};
use serde::Deserialize;

pub(super) fn routes() -> Router<Console> {
    Router::new()
        .route("/messages", get(messages))
        .route("/messages/{id}", get(message))
        .route(
            "/namespaces/{namespace}/deliveries/{id}/history",
            get(delivery_history),
        )
}

async fn messages(
    State(state): State<Console>,
    headers: HeaderMap,
    Query(query): Query<MessageQuery>,
) -> Result<Json<inspect::MessageList>, AdminError> {
    let (_, _, grants) = state.identify(&headers, false, true)?;
    let query = query.validate().map_err(AdminError::Invalid)?;
    if let Some(namespace) = &query.scope.namespace {
        grants.require(Role::Viewer, Some(namespace))?;
    }
    let allowed = grants.allowed_namespaces(Role::Viewer)?;
    Ok(Json(state.shared.reader.messages(query, allowed).await?))
}

#[derive(Deserialize)]
struct DetailQuery {
    #[serde(default)]
    payload: bool,
    before: Option<i64>,
}

async fn message(
    State(state): State<Console>,
    headers: HeaderMap,
    Path(id): Path<i64>,
    Query(query): Query<DetailQuery>,
) -> Result<Json<inspect::MessageDetail>, AdminError> {
    let role = if query.payload {
        Role::Operator
    } else {
        Role::Viewer
    };
    let (actor, _, grants) = state.identify(&headers, false, true)?;
    let allowed = grants.allowed_namespaces(role)?;
    if id <= 0 || query.before.is_some_and(|id| id <= 0) {
        return Err(AdminError::Invalid("Invalid message identifier."));
    }
    let data = state
        .shared
        .reader
        .message(id, query.payload, query.before.unwrap_or(i64::MAX), allowed)
        .await?
        .ok_or(AdminError::Missing)?;
    if query.payload {
        record(&state, &actor, "message.payload", id.to_string()).await?;
    }
    Ok(Json(data))
}

async fn delivery_history(
    State(state): State<Console>,
    headers: HeaderMap,
    Path((namespace, id)): Path<(String, i64)>,
) -> Result<Json<inspect::DeliveryWithHistory>, AdminError> {
    state.authorize_namespace(&headers, Role::Viewer, Some(&namespace), false, true)?;
    if id <= 0 {
        return Err(AdminError::Invalid("Invalid delivery ID."));
    }
    state
        .shared
        .reader
        .delivery_history(namespace, id)
        .await?
        .map(Json)
        .ok_or(AdminError::Missing)
}
