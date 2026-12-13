use super::session::Role;
use super::{AdminError, Console};
use crate::broker::access::Access;
use crate::broker::scope::{Scope, query_number};
use crate::broker::telemetry::{self, DiagnosticQuery};
use axum::extract::{Query, State};
use axum::http::HeaderMap;
use axum::response::IntoResponse;
use axum::response::Response;
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::routing::get;
use axum::{Json, Router};
use futures_util::stream;
use serde::Deserialize;
use serde_json::{Value, json};
use std::time::Duration;

pub(super) fn routes() -> Router<Console> {
    Router::new()
        .route("/statistics", get(statistics))
        .route("/telemetry/live", get(live))
        .route("/telemetry/history", get(history))
        .route("/telemetry/diagnostics", get(diagnostics))
}

async fn statistics(
    State(state): State<Console>,
    headers: HeaderMap,
) -> Result<Json<Value>, AdminError> {
    state.authorize(&headers, Role::Admin, false, true)?;
    Ok(Json(state.statistics.response()))
}

async fn live(
    State(state): State<Console>,
    headers: HeaderMap,
    Query(scope): Query<Scope>,
) -> Result<Response, AdminError> {
    scope.validate().map_err(AdminError::Invalid)?;
    let (_, _, grants) = state.identify(&headers, false, false)?;
    grants.require(Role::Viewer, scope.namespace.as_deref())?;
    let target = state.shared.target.as_ref().map(Access::subscribe);
    let permit = state
        .shared
        .streams
        .clone()
        .try_acquire_owned()
        .map_err(|_| AdminError::Busy)?;
    let events = stream::unfold(
        (
            state,
            headers,
            scope,
            target,
            permit,
            tokio::time::interval(telemetry::INTERVAL),
        ),
        |(state, headers, scope, mut target, permit, mut ticks)| async move {
            ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            tokio::select! {
                _=state.shared.shutdown.cancelled()=>return None,
                _=async {
                    if let Some(policy) = &mut target {
                        let _ = policy.changed().await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                }=>return None,
                _=ticks.tick()=>{},
            }
            let (_, _, grants) = state.identify(&headers, false, false).ok()?;
            grants
                .require(Role::Viewer, scope.namespace.as_deref())
                .ok()?;
            let mut value = state.shared.telemetry.live(scope.clone()).await.ok()?;
            if scope.kind.is_some() {
                value["targetHistoryEnabled"] =
                    json!(state.shared.config.current().history.contains(&scope));
            }
            state
                .authorize_namespace(
                    &headers,
                    Role::Viewer,
                    scope.namespace.as_deref(),
                    false,
                    false,
                )
                .ok()?;
            if grants.broker.is_some() {
                let reason = state.shared.health.not_ready_reason(&state.shared.shutdown);
                value["ready"] = json!(reason.is_none());
                value["readinessReason"] = json!(reason);
                value["amqpEnabled"] = json!(state.shared.deployment.amqp_enabled);
            } else if let Some(sample) = value.as_object_mut() {
                sample.remove("global");
            }
            let event = Event::default().event("sample").data(value.to_string());
            Some((
                Ok::<_, std::convert::Infallible>(event),
                (state, headers, scope, target, permit, ticks),
            ))
        },
    );
    Ok(Sse::new(events)
        .keep_alive(KeepAlive::new().interval(Duration::from_secs(10)))
        .into_response())
}

#[derive(Deserialize)]
struct HistoryQuery {
    #[serde(flatten)]
    scope: Scope,
    #[serde(default, deserialize_with = "query_number")]
    minutes: Option<i64>,
    aggregation: Option<HistoryAggregation>,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum HistoryAggregation {
    Overview,
    Peaks,
}

async fn history(
    State(state): State<Console>,
    headers: HeaderMap,
    Query(query): Query<HistoryQuery>,
) -> Result<Json<Value>, AdminError> {
    query.scope.validate().map_err(AdminError::Invalid)?;
    state.authorize_namespace(
        &headers,
        Role::Viewer,
        query.scope.namespace.as_deref(),
        false,
        true,
    )?;
    let minutes = query.minutes.unwrap_or(60);
    if !(1..=1440).contains(&minutes) {
        return Err(AdminError::Invalid(
            "Select a window between 1 minute and 24 hours.",
        ));
    }
    let telemetry = &state.shared.telemetry;
    let result = match query.aggregation {
        Some(HistoryAggregation::Overview) if query.scope.key() == "broker" => {
            telemetry.overview_history(minutes).await?
        }
        Some(HistoryAggregation::Overview) => {
            return Err(AdminError::Invalid("Overview history is broker-wide."));
        }
        Some(HistoryAggregation::Peaks) => telemetry.history(query.scope, minutes, true).await?,
        None => telemetry.history(query.scope, minutes, false).await?,
    };
    Ok(Json(result))
}

async fn diagnostics(
    State(state): State<Console>,
    headers: HeaderMap,
    Query(mut query): Query<DiagnosticQuery>,
) -> Result<Json<Value>, AdminError> {
    state.authorize(&headers, Role::Viewer, false, true)?;
    if !matches!(query.kind.as_str(), "log" | "trace")
        || query.component.as_deref().is_some_and(|component| {
            !matches!(
                component,
                "broker" | "http" | "amqp" | "storage" | "webhook"
            )
        })
        || query
            .from_ms
            .is_some_and(|from| from < 0 || query.to_ms.is_some_and(|to| from > to))
        || query.to_ms.is_some_and(|to| to < 0)
        || query
            .level
            .as_deref()
            .is_some_and(|level| !matches!(level, "INFO" | "WARN" | "ERROR"))
        || query
            .trace_id
            .as_ref()
            .is_some_and(|id| id.len() != 32 || !id.bytes().all(|byte| byte.is_ascii_hexdigit()))
    {
        return Err(AdminError::Invalid("Invalid diagnostic filter."));
    }
    if let Some(trace_id) = &mut query.trace_id {
        trace_id.make_ascii_lowercase();
    }
    Ok(Json(state.shared.telemetry.diagnostics(query).await?))
}
