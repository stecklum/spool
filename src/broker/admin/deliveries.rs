use super::resources::DeliveryStateQuery;
use super::session::Role;
use super::{AdminError, Console};
use crate::broker::store::delivery_pause::{DeliveryState, DeliveryStateInput};
use axum::extract::{Query, State};
use axum::http::HeaderMap;
use axum::routing::get;
use axum::{Json, Router};

pub(super) fn routes() -> Router<Console> {
    Router::new().route(
        "/resources/delivery-state",
        get(delivery_state).put(set_delivery_state),
    )
}

async fn delivery_state(
    State(state): State<Console>,
    headers: HeaderMap,
    Query(query): Query<DeliveryStateQuery>,
) -> Result<Json<DeliveryState>, AdminError> {
    let (namespace, target) = query.parse()?;
    let (_, guard) = state.authorize_namespace(
        &headers,
        Role::Viewer,
        Some(namespace.as_str()),
        false,
        true,
    )?;
    Ok(Json(
        state
            .shared
            .store
            .with_access_guard(guard)
            .delivery_state(namespace, target)
            .await?,
    ))
}

async fn set_delivery_state(
    State(state): State<Console>,
    headers: HeaderMap,
    Query(query): Query<DeliveryStateQuery>,
    Json(input): Json<DeliveryStateInput>,
) -> Result<Json<DeliveryState>, AdminError> {
    let (namespace, target) = query.parse()?;
    let (identity, guard) =
        state.authorize_namespace(&headers, Role::Admin, Some(namespace.as_str()), true, true)?;
    let delivery_state = state
        .shared
        .store
        .with_access_guard(guard)
        .set_delivery_state(namespace, target, input.paused, identity.label())
        .await?;
    state.shared.telemetry.invalidate_targets();
    Ok(Json(delivery_state))
}
