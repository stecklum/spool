#[cfg(test)]
mod tests;

use std::{
    io,
    sync::{Arc, atomic::AtomicU64},
};

use axum::{
    Json, Router,
    extract::{Path, Request, State},
    http::{HeaderMap, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use opentelemetry::global;
use opentelemetry_http::HeaderExtractor;
use reqwest::header::{AUTHORIZATION, WWW_AUTHENTICATE};
use serde::{Deserialize, Serialize};
use subtle::ConstantTimeEq;
use tokio::sync::mpsc::{self, error::TrySendError};
use tokio_util::sync::CancellationToken;
use tracing::Instrument;
use tracing_opentelemetry::OpenTelemetrySpanExt;

use crate::{
    config::ApiToken,
    event::Event,
    event_index::{DeadLetter, EventStatus, EventStatusView, SharedEventIndex},
    metrics::SpoolMetrics,
    storage::{AcceptDecision, StorageHandle},
};
use crate::{config::Config, event::TracedEvent};

#[derive(Clone)]
struct AuthState {
    token: Arc<ApiToken>,
}

#[derive(Clone)]
struct ApiState {
    sender: mpsc::Sender<TracedEvent>,
    storage: StorageHandle,
    next_id: Arc<AtomicU64>,
    event_index: SharedEventIndex,
    metrics: Arc<SpoolMetrics>,
}

impl ApiState {
    fn new(
        sender: mpsc::Sender<TracedEvent>,
        storage: StorageHandle,
        next_id: Arc<AtomicU64>,
        event_index: SharedEventIndex,
        metrics: Arc<SpoolMetrics>,
    ) -> Self {
        Self {
            sender,
            storage,
            next_id,
            event_index,
            metrics,
        }
    }
}

#[derive(Deserialize)]
struct CreateEventRequest {
    topic: String,
}

#[derive(Serialize)]
struct CreateEventResponse {
    id: u64,
    status: EventStatus,
}

impl CreateEventResponse {
    fn new(id: u64, status: EventStatus) -> Self {
        Self { id, status }
    }
}

async fn authentication_middleware(
    State(auth): State<AuthState>,
    request: Request,
    next: Next,
) -> Response {
    let unauthorized =
        || (StatusCode::UNAUTHORIZED, [(WWW_AUTHENTICATE, "Bearer")]).into_response();

    let authorization_headers = request.headers().get_all(AUTHORIZATION);
    let mut values = authorization_headers.iter();

    let Some(value) = values.next() else {
        return unauthorized();
    };

    if values.next().is_some() {
        return unauthorized();
    }

    let Ok(value) = value.to_str() else {
        return unauthorized();
    };

    let Some((scheme, token)) = value.split_once(' ') else {
        return unauthorized();
    };

    let token = token.trim_start_matches(' ');

    if !scheme.eq_ignore_ascii_case("Bearer") || token.is_empty() {
        return unauthorized();
    }

    if !bool::from(token.as_bytes().ct_eq(auth.token.as_bytes())) {
        return unauthorized();
    }

    next.run(request).await
}

async fn liveness() -> &'static str {
    "ok"
}

async fn enqueue_event(
    State(state): State<ApiState>,
    headers: HeaderMap,
    Json(request): Json<CreateEventRequest>,
) -> Result<(StatusCode, Json<CreateEventResponse>), StatusCode> {
    let parent_context = global::get_text_map_propagator(|propagator| {
        propagator.extract(&HeaderExtractor(&headers))
    });

    let span = tracing::info_span!(
        "spool.http_request",
        otel.kind = "server",
        http.route = "/events"
    );

    let _ = span.set_parent(parent_context);

    async move {
        let Some(key) = extract_header_value(&headers, "idempotency-key")? else {
            return accept_topic(&state, &request.topic, None).await;
        };

        let is_valid = !key.is_empty()
            && key.len() <= 128
            && key
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'));

        if !is_valid {
            return Err(StatusCode::BAD_REQUEST);
        }

        accept_topic(&state, &request.topic, Some(key)).await
    }
    .instrument(span)
    .await
}

async fn list_dead_letters(
    State(state): State<ApiState>,
) -> Result<(StatusCode, Json<Vec<DeadLetter>>), StatusCode> {
    match state.event_index.lock() {
        Ok(dead_letters) => Ok((StatusCode::OK, Json(dead_letters.list_failed()))),
        Err(_) => Err(StatusCode::SERVICE_UNAVAILABLE),
    }
}

async fn redrive_dead_letter(
    State(state): State<ApiState>,
    Path(id): Path<u64>,
) -> Result<(StatusCode, Json<CreateEventResponse>), StatusCode> {
    let failed_event = {
        let index = state
            .event_index
            .lock()
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;

        index.get_failed(id).ok_or(StatusCode::NOT_FOUND)?
    };

    accept_topic(&state, &failed_event.topic, None).await
}

fn extract_header_value<'a>(
    headers: &'a HeaderMap,
    key: &str,
) -> Result<Option<&'a str>, StatusCode> {
    let mut values = headers.get_all(key).iter();
    let value = values.next();

    if values.next().is_some() {
        return Err(StatusCode::BAD_REQUEST);
    }

    value
        .map(|value| value.to_str().map_err(|_| StatusCode::BAD_REQUEST))
        .transpose()
}

#[tracing::instrument(
    name = "spool.accept_event",
    skip_all,
    fields(event_id = tracing::field::Empty)
)]
async fn accept_topic(
    state: &ApiState,
    topic: &str,
    idempotency_key: Option<&str>,
) -> Result<(StatusCode, Json<CreateEventResponse>), StatusCode> {
    let topic = topic.trim();

    if topic.is_empty() || topic.len() > 128 {
        tracing::warn!("event rejected: invalid topic");
        return Err(StatusCode::BAD_REQUEST);
    }

    if let Some(key) = idempotency_key {
        let existing = {
            let index = state.event_index.lock().map_err(|_| {
                tracing::error!(operation = "idempotency_lookup", "event index unavailable");
                StatusCode::SERVICE_UNAVAILABLE
            })?;

            index.find_key(key)
        };

        if let Some((id, existing_topic)) = existing {
            tracing::Span::current().record("event_id", id);
            if existing_topic == topic {
                let status_view = get_status_view(id, state)?;

                match status_view {
                    Some(view) => {
                        tracing::debug!(event_id = id, "existing event reused");
                        return Ok((
                            StatusCode::OK,
                            Json(CreateEventResponse::new(id, view.status)),
                        ));
                    }
                    None => {
                        tracing::error!(event_id = id, "existing event status unavailable");
                        return Err(StatusCode::SERVICE_UNAVAILABLE);
                    }
                };
            } else {
                tracing::warn!(event_id = id, "event rejected: idempotency conflict");
                return Err(StatusCode::CONFLICT);
            }
        }
    }

    let permit = state.sender.try_reserve().map_err(|error| match error {
        TrySendError::Full(_) => {
            tracing::warn!("event rejected: input channel full");
            StatusCode::TOO_MANY_REQUESTS
        }
        TrySendError::Closed(_) => {
            tracing::error!("event rejected: input channel closed");
            StatusCode::SERVICE_UNAVAILABLE
        }
    })?;

    let id = state
        .next_id
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);

    let event = Event::new(id, topic);
    let traced_event = TracedEvent::new(tracing::Span::current().context(), event);

    match state
        .storage
        .accept_event(id, topic.to_owned(), idempotency_key.map(|s| s.to_owned()))
        .await
        .map_err(|error| {
            tracing::error!(event_id = id, error = %error, "event acceptance failed: storage unavailable");
            StatusCode::SERVICE_UNAVAILABLE
        })? {
        AcceptDecision::Created { id } => {
            tracing::Span::current().record("event_id", id);
            permit.send(traced_event);
            tracing::info!(event_id = id, "event accepted");

            state.metrics.record_accepted();

            Ok((
                StatusCode::ACCEPTED,
                Json(CreateEventResponse::new(id, EventStatus::Queued)),
            ))
        }
        AcceptDecision::Existing { id } => {
            drop(permit);
            tracing::Span::current().record("event_id", id);
            let status_view = get_status_view(id, state)?;
            match status_view {
                Some(view) => {
                    tracing::debug!(event_id = id, "existing event reused");

                    Ok((
                        StatusCode::OK,
                        Json(CreateEventResponse::new(id, view.status)),
                    ))
                }
                None => {
                    tracing::error!(event_id = id, "existing event status unavailable");
                    Err(StatusCode::SERVICE_UNAVAILABLE)
                }
            }
        }
        AcceptDecision::Conflict => {
            tracing::warn!("event rejected: idempotency conflict");
            Err(StatusCode::CONFLICT)
        }
    }
}

async fn get_event_status(
    State(state): State<ApiState>,
    Path(id): Path<u64>,
) -> Result<(StatusCode, Json<EventStatusView>), StatusCode> {
    let status = get_status_view(id, &state)?;

    match status {
        Some(status) => Ok((StatusCode::OK, Json(status))),
        None => Err(StatusCode::NOT_FOUND),
    }
}

fn get_status_view(id: u64, state: &ApiState) -> Result<Option<EventStatusView>, StatusCode> {
    let index = state
        .event_index
        .lock()
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;

    Ok(index.get_status(id))
}

fn router(auth_state: AuthState, api_state: ApiState) -> Router {
    let protected = Router::new()
        .route("/events", post(enqueue_event))
        .route("/events/{id}", get(get_event_status))
        .route("/dead-letters", get(list_dead_letters))
        .route("/dead-letters/{id}/redrive", post(redrive_dead_letter))
        .route_layer(middleware::from_fn_with_state(
            auth_state,
            authentication_middleware,
        ));

    Router::new()
        .route("/livez", get(liveness))
        .merge(protected)
        .with_state(api_state)
}

pub(crate) async fn run(
    sender: mpsc::Sender<TracedEvent>,
    shutdown: CancellationToken,
    storage: StorageHandle,
    next_id: u64,
    event_index: SharedEventIndex,
    config: &Config,
    metrics: Arc<SpoolMetrics>,
) -> Result<(), io::Error> {
    let api_state = ApiState::new(
        sender,
        storage,
        Arc::new(AtomicU64::new(next_id)),
        event_index,
        metrics,
    );

    let auth_state = AuthState {
        token: Arc::new(config.api_token.clone()),
    };

    let listener = tokio::net::TcpListener::bind(config.bind_addr).await?;

    axum::serve(listener, router(auth_state, api_state))
        .with_graceful_shutdown(async move { shutdown.cancelled().await })
        .await?;

    Ok(())
}
