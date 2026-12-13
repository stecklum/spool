use super::resources::DeliveryStateQuery;
use super::session::Role;
use super::{AdminError, Console};
use crate::broker::retry::{self, PolicyUpdate, RetryPolicy};
use crate::broker::store::StoreError;
use crate::broker::store::retry_policy::{PolicyView, RetrySettings};
use axum::extract::{Query, State};
use axum::http::HeaderMap;
use axum::routing::get;
use axum::{Json, Router};
use serde::{Deserialize, Serialize};

// The console gets the editor contract with the policy, including after updates.
// Management clients and the control socket continue to receive just PolicyView.
#[derive(Serialize)]
struct EditablePolicy {
    #[serde(flatten)]
    policy: PolicyView,
    defaults: RetrySettings,
    limits: RetryLimits,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct RetryLimits {
    min_delay_ms: i64,
    max_delay_ms: i64,
    min_attempts: u8,
    max_attempts: u8,
    min_multiplier: u8,
    max_multiplier: u8,
    multiplier_scale: u8,
}

fn editable(policy: PolicyView) -> Json<EditablePolicy> {
    Json(EditablePolicy {
        policy,
        defaults: RetryPolicy::default().into(),
        limits: RetryLimits {
            min_delay_ms: retry::MIN_DELAY_MS,
            max_delay_ms: retry::MAX_DELAY_MS,
            min_attempts: retry::MIN_ATTEMPTS,
            max_attempts: retry::ATTEMPT_LIMIT,
            min_multiplier: retry::MIN_MULTIPLIER,
            max_multiplier: retry::MAX_MULTIPLIER,
            multiplier_scale: retry::MULTIPLIER_SCALE,
        },
    })
}

pub(super) fn routes() -> Router<Console> {
    Router::new().route(
        "/resources/retry-policy",
        get(get_retry).put(set_retry).delete(reset_retry),
    )
}

async fn get_retry(
    State(state): State<Console>,
    headers: HeaderMap,
    Query(query): Query<DeliveryStateQuery>,
) -> Result<Json<EditablePolicy>, AdminError> {
    let (ns, target) = query.parse()?;
    let (_, guard) =
        state.authorize_namespace(&headers, Role::Viewer, Some(ns.as_str()), false, true)?;
    Ok(editable(
        state
            .shared
            .store
            .with_access_guard(guard)
            .retry_policy(ns, target)
            .await?,
    ))
}

async fn set_retry(
    State(state): State<Console>,
    headers: HeaderMap,
    Query(query): Query<DeliveryStateQuery>,
    Json(input): Json<PolicyUpdate>,
) -> Result<Json<EditablePolicy>, AdminError> {
    let policy = input.policy().map_err(AdminError::Invalid)?;
    change_retry(state, headers, query, Some(policy), input.expected_revision).await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct ResetRetry {
    expected_revision: i64,
}

async fn reset_retry(
    State(state): State<Console>,
    headers: HeaderMap,
    Query(query): Query<DeliveryStateQuery>,
    Json(input): Json<ResetRetry>,
) -> Result<Json<EditablePolicy>, AdminError> {
    change_retry(state, headers, query, None, input.expected_revision).await
}

async fn change_retry(
    state: Console,
    headers: HeaderMap,
    query: DeliveryStateQuery,
    policy: Option<RetryPolicy>,
    expected: i64,
) -> Result<Json<EditablePolicy>, AdminError> {
    let (ns, target) = query.parse()?;
    let (identity, guard) =
        state.authorize_namespace(&headers, Role::Admin, Some(ns.as_str()), true, true)?;
    if expected <= 0 {
        return Err(AdminError::Invalid("Invalid retry policy revision."));
    }
    state
        .shared
        .store
        .with_access_guard(guard)
        .configure_retry(ns, target, policy, expected, identity.label())
        .await
        .map(editable)
        .map_err(|error| match error {
            StoreError::AdminConflict => AdminError::Conflict(
                "This retry policy changed. Close the dialog and review the current settings.",
            ),
            other => other.into(),
        })
}
