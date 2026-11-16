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

#[cfg(test)]
mod tests {
    use std::{sync::Mutex, time::Duration};

    use tokio::{sync::mpsc::error::TryRecvError, time::timeout};

    use crate::{
        config::RawConfig,
        delivery::{DeliveryError, DeliveryOutcome},
        event_index::EventIndex,
        journal::{JournalRecord, recover},
        results::collect_results,
        storage::{StorageError, StorageWriter},
        test_support::TestServer,
    };

    use super::*;

    const TEST_TOKEN: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

    fn test_auth_state() -> AuthState {
        let config = Config::try_from(RawConfig {
            bind_addr: Some("127.0.0.1:0".to_owned()),
            journal_path: Some("test-events.jsonl".to_owned()),
            api_token: Some(TEST_TOKEN.to_owned()),
            ..RawConfig::default()
        })
        .expect("invalid test configuration");

        AuthState {
            token: Arc::new(config.api_token),
        }
    }

    #[derive(Deserialize)]
    struct AcceptedResponse {
        id: u64,
        status: String,
    }

    #[tokio::test(flavor = "current_thread")]
    async fn authentication_rejects_missing_or_invalid_token() {
        let directory = tempfile::tempdir().expect("failed to create temp directory");
        let path = directory.path().join("events.jsonl");

        timeout(Duration::from_secs(10), async {
            let event_index = Arc::new(Mutex::new(EventIndex::default()));
            let (storage, writer_handle) =
                StorageWriter::start_writer(&path, Arc::clone(&event_index))
                    .await
                    .expect("failed to start storage writer");
            let (sender, _receiver) = mpsc::channel::<TracedEvent>(1);
            let state = ApiState::new(
                sender,
                storage.clone(),
                Arc::new(AtomicU64::new(1)),
                event_index,
                Arc::new(SpoolMetrics::new(&global::meter("spool"))),
            );
            let mut server = TestServer::start(router(test_auth_state(), state)).await;
            let client = reqwest::Client::new();

            server.endpoint.set_path("/livez");
            let liveness = client
                .get(server.endpoint.clone())
                .send()
                .await
                .expect("liveness request failed");

            server.endpoint.set_path("/events/42");
            let missing = client
                .get(server.endpoint.clone())
                .send()
                .await
                .expect("request without token failed");
            let invalid = client
                .get(server.endpoint.clone())
                .bearer_auth("ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff")
                .send()
                .await
                .expect("request with invalid token failed");
            let authorized = client
                .get(server.endpoint.clone())
                .bearer_auth(TEST_TOKEN)
                .send()
                .await
                .expect("authenticated status request failed");

            server.endpoint.set_path("/events");
            let missing_post = client
                .post(server.endpoint.clone())
                .json(&serde_json::json!({ "topic": "invoice.created" }))
                .send()
                .await
                .expect("POST without token failed");

            drop(client);
            server.shutdown().await;
            drop(storage);
            writer_handle.await.expect("storage writer panicked");

            assert_eq!(liveness.status(), StatusCode::OK);
            assert_eq!(missing.status(), StatusCode::UNAUTHORIZED);
            assert_eq!(missing.headers().get(WWW_AUTHENTICATE).unwrap(), "Bearer");
            assert_eq!(invalid.status(), StatusCode::UNAUTHORIZED);
            assert_eq!(authorized.status(), StatusCode::NOT_FOUND);
            assert_eq!(missing_post.status(), StatusCode::UNAUTHORIZED);
            assert_eq!(
                missing_post.headers().get(WWW_AUTHENTICATE).unwrap(),
                "Bearer"
            );
        })
        .await
        .expect("authentication test timed out");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn authorized_event_can_be_persisted() {
        let directory = tempfile::tempdir().expect("failed to create temp directory");
        let path = directory.path().join("events.jsonl");

        timeout(Duration::from_secs(10), async {
            let event_index = Arc::new(Mutex::new(EventIndex::default()));
            let (storage, writer_handle) =
                StorageWriter::start_writer(&path, Arc::clone(&event_index))
                    .await
                    .expect("failed to start storage writer");
            let (sender, mut receiver) = mpsc::channel::<TracedEvent>(2);
            let state = ApiState::new(
                sender,
                storage.clone(),
                Arc::new(AtomicU64::new(42)),
                event_index,
                Arc::new(SpoolMetrics::new(&global::meter("spool"))),
            );
            let mut server = TestServer::start(router(test_auth_state(), state)).await;
            let client = reqwest::Client::new();
            let payload = serde_json::json!({ "topic": "invoice.created" });

            server.endpoint.set_path("/events");
            let response = client
                .post(server.endpoint.clone())
                .bearer_auth(TEST_TOKEN)
                .json(&payload)
                .send()
                .await
                .expect("authenticated acceptance request failed");
            assert_eq!(response.status(), StatusCode::ACCEPTED);
            let accepted: AcceptedResponse =
                response.json().await.expect("invalid acceptance JSON");
            let journal_after_acceptance = tokio::fs::read(&path)
                .await
                .expect("failed to read journal after acceptance");
            let queued_event = receiver.try_recv().expect("accepted event was not queued");
            assert!(matches!(receiver.try_recv(), Err(TryRecvError::Empty)));

            server
                .endpoint
                .set_path(&format!("/events/{}", accepted.id));
            let status_response = client
                .get(server.endpoint.clone())
                .bearer_auth(TEST_TOKEN)
                .send()
                .await
                .expect("authenticated status request failed");
            assert_eq!(status_response.status(), StatusCode::OK);
            let status_body: serde_json::Value =
                status_response.json().await.expect("invalid status JSON");

            server.endpoint.set_path("/events");
            let unauthorized = client
                .post(server.endpoint.clone())
                .json(&payload)
                .send()
                .await
                .expect("acceptance request without token failed");
            let unauthorized_status = unauthorized.status();
            drop(unauthorized);
            let journal_after_rejection = tokio::fs::read(&path)
                .await
                .expect("failed to read journal after unauthorized request");
            let remaining = receiver.try_recv();

            drop(client);
            server.shutdown().await;
            drop(storage);
            writer_handle.await.expect("storage writer panicked");

            assert_eq!(accepted.status, "queued");
            assert_eq!(queued_event.event.id(), accepted.id);
            assert_eq!(queued_event.event.topic(), "invoice.created");
            assert_eq!(
                status_body,
                serde_json::json!({
                    "id": accepted.id,
                    "topic": "invoice.created",
                    "status": "queued"
                })
            );
            let records: Vec<JournalRecord> = std::str::from_utf8(&journal_after_acceptance)
                .expect("journal is not UTF-8")
                .lines()
                .map(|line| serde_json::from_str(line).expect("invalid JSONL record"))
                .collect();
            assert_eq!(
                records,
                vec![JournalRecord::Accepted {
                    id: accepted.id,
                    topic: "invoice.created".to_owned(),
                    idempotency_key: None,
                }]
            );
            assert_eq!(unauthorized_status, StatusCode::UNAUTHORIZED);
            assert_eq!(journal_after_rejection, journal_after_acceptance);
            assert!(matches!(remaining, Err(TryRecvError::Empty)));
            assert_eq!(
                tokio::fs::read(&path)
                    .await
                    .expect("failed to read final journal"),
                journal_after_acceptance
            );
        })
        .await
        .expect("authorized persistence test timed out");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn event_status_reflects_terminal_state() {
        let directory = tempfile::tempdir().expect("failed to create temp directory");
        let path = directory.path().join("events.jsonl");

        timeout(Duration::from_secs(10), async {
            let event_index = Arc::new(Mutex::new(EventIndex::default()));
            let (storage, writer_handle) =
                StorageWriter::start_writer(&path, Arc::clone(&event_index))
                    .await
                    .expect("failed to start storage writer");
            storage
                .append(JournalRecord::Accepted {
                    id: 42,
                    topic: "invoice.created".to_owned(),
                    idempotency_key: None,
                })
                .await
                .expect("failed to persist accepted event");

            let (sender, _receiver) = mpsc::channel::<TracedEvent>(8);
            let state = ApiState::new(
                sender,
                storage.clone(),
                Arc::new(AtomicU64::new(44)),
                event_index,
                Arc::new(SpoolMetrics::new(&global::meter("spool"))),
            );
            let mut server = TestServer::start(router(test_auth_state(), state)).await;
            server.endpoint.set_path("/events/42");
            let client = reqwest::Client::new();

            let response = client
                .get(server.endpoint.clone())
                .bearer_auth(TEST_TOKEN)
                .send()
                .await
                .expect("queued status request failed");
            assert_eq!(response.status(), StatusCode::OK);
            let body: serde_json::Value = response.json().await.expect("invalid status JSON");
            assert_eq!(
                body,
                serde_json::json!({ "id": 42, "topic": "invoice.created", "status": "queued" })
            );

            storage
                .append(JournalRecord::Delivered { id: 42 })
                .await
                .expect("failed to persist delivered event");
            let response = client
                .get(server.endpoint.clone())
                .bearer_auth(TEST_TOKEN)
                .send()
                .await
                .expect("delivered status request failed");
            assert_eq!(response.status(), StatusCode::OK);
            let body: serde_json::Value = response.json().await.expect("invalid status JSON");
            assert_eq!(
                body,
                serde_json::json!({ "id": 42, "topic": "invoice.created", "status": "delivered" })
            );

            for record in [
                JournalRecord::Accepted {
                    id: 43,
                    topic: "payment.received".to_owned(),
                    idempotency_key: None,
                },
                JournalRecord::Failed { id: 43 },
            ] {
                storage
                    .append(record)
                    .await
                    .expect("failed to persist failed event state");
            }
            server.endpoint.set_path("/events/43");
            let response = client
                .get(server.endpoint.clone())
                .bearer_auth(TEST_TOKEN)
                .send()
                .await
                .expect("failed status request failed");
            assert_eq!(response.status(), StatusCode::OK);
            let body: serde_json::Value = response.json().await.expect("invalid status JSON");
            assert_eq!(
                body,
                serde_json::json!({ "id": 43, "topic": "payment.received", "status": "failed" })
            );

            server.endpoint.set_path("/events/999");
            let response = client
                .get(server.endpoint.clone())
                .bearer_auth(TEST_TOKEN)
                .send()
                .await
                .expect("unknown event status request failed");
            assert_eq!(response.status(), StatusCode::NOT_FOUND);
            drop(response);

            drop(client);
            server.shutdown().await;
            drop(storage);
            writer_handle.await.expect("storage writer panicked");
        })
        .await
        .expect("event status test timed out");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn idempotency_key_prevents_duplicate_acceptance() {
        let directory = tempfile::tempdir().expect("failed to create temp directory");
        let path = directory.path().join("events.jsonl");

        // Old journals have no idempotency_key field.
        let old_record: JournalRecord =
            serde_json::from_str(r#"{"type":"accepted","id":7,"topic":"payment.received"}"#)
                .expect("accepted record without idempotency key should deserialize");
        assert_eq!(
            old_record,
            JournalRecord::Accepted {
                id: 7,
                topic: "payment.received".to_owned(),
                idempotency_key: None,
            }
        );

        timeout(Duration::from_secs(10), async {
            let event_index = Arc::new(Mutex::new(EventIndex::default()));
            let (storage, writer_handle) =
                StorageWriter::start_writer(&path, Arc::clone(&event_index))
                    .await
                    .expect("failed to start storage writer");
            let (sender, mut receiver) = mpsc::channel::<TracedEvent>(8);
            let state = ApiState::new(
                sender,
                storage.clone(),
                Arc::new(AtomicU64::new(42)),
                event_index,
                Arc::new(SpoolMetrics::new(&global::meter("spool"))),
            );
            let mut server = TestServer::start(router(test_auth_state(), state)).await;
            server.endpoint.set_path("/events");
            let client = reqwest::Client::new();

            let response = client
                .post(server.endpoint.clone())
                .bearer_auth(TEST_TOKEN)
                .header("Idempotency-Key", "request-42")
                .json(&serde_json::json!({ "topic": "invoice.created" }))
                .send()
                .await
                .expect("first acceptance request failed");
            assert_eq!(response.status(), StatusCode::ACCEPTED);
            let first: AcceptedResponse = response.json().await.expect("invalid first response");

            let response = client
                .post(server.endpoint.clone())
                .bearer_auth(TEST_TOKEN)
                .header("Idempotency-Key", "request-42")
                .json(&serde_json::json!({ "topic": "invoice.created" }))
                .send()
                .await
                .expect("repeated acceptance request failed");
            assert_eq!(response.status(), StatusCode::OK);
            let second: AcceptedResponse = response.json().await.expect("invalid second response");
            assert_eq!(first.id, second.id);
            assert_eq!(first.status, "queued");
            assert_eq!(second.status, "queued");

            let traced_evemt = receiver.try_recv().expect("accepted event was not queued");
            assert_eq!(traced_evemt.event.id(), first.id);
            assert_eq!(traced_evemt.event.topic(), "invoice.created");
            assert!(matches!(receiver.try_recv(), Err(TryRecvError::Empty)));

            let content = tokio::fs::read_to_string(&path)
                .await
                .expect("failed to read journal after repeated request");
            let records: Vec<JournalRecord> = content
                .lines()
                .map(|line| serde_json::from_str(line).expect("invalid JSONL record"))
                .collect();
            assert_eq!(
                records,
                vec![JournalRecord::Accepted {
                    id: first.id,
                    topic: "invoice.created".to_owned(),
                    idempotency_key: Some("request-42".to_owned()),
                }]
            );

            let response = client
                .post(server.endpoint.clone())
                .bearer_auth(TEST_TOKEN)
                .header("Idempotency-Key", "request-42")
                .json(&serde_json::json!({ "topic": "payment.received" }))
                .send()
                .await
                .expect("conflicting acceptance request failed");
            assert_eq!(response.status(), StatusCode::CONFLICT);
            drop(response);
            assert!(matches!(receiver.try_recv(), Err(TryRecvError::Empty)));
            assert_eq!(
                tokio::fs::read_to_string(&path)
                    .await
                    .expect("failed to read journal after conflict"),
                content
            );

            drop(client);
            server.shutdown().await;
            drop(storage);
            writer_handle.await.expect("storage writer panicked");
            assert_eq!(
                tokio::fs::read_to_string(&path)
                    .await
                    .expect("failed to read final journal"),
                content
            );
        })
        .await
        .expect("idempotency key test timed out");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn idempotency_survives_concurrent_requests_and_restart() {
        let directory = tempfile::tempdir().expect("failed to create temp directory");
        let path = directory.path().join("events.jsonl");

        timeout(Duration::from_secs(10), async {
            let event_index = Arc::new(Mutex::new(EventIndex::default()));
            let (storage, writer_handle) =
                StorageWriter::start_writer(&path, Arc::clone(&event_index))
                    .await
                    .expect("failed to start storage writer");
            // Both requests must be able to reserve a queue slot.
            let (sender, mut receiver) = mpsc::channel::<TracedEvent>(8);
            let state = ApiState::new(
                sender,
                storage.clone(),
                Arc::new(AtomicU64::new(42)),
                event_index,
                Arc::new(SpoolMetrics::new(&global::meter("spool"))),
            );
            let mut server = TestServer::start(router(test_auth_state(), state)).await;
            server.endpoint.set_path("/events");
            let client = reqwest::Client::new();

            let first_request = client
                .post(server.endpoint.clone())
                .bearer_auth(TEST_TOKEN)
                .header("Idempotency-Key", "request-42")
                .json(&serde_json::json!({ "topic": "invoice.created" }));
            let second_request = client
                .post(server.endpoint.clone())
                .bearer_auth(TEST_TOKEN)
                .header("Idempotency-Key", "request-42")
                .json(&serde_json::json!({ "topic": "invoice.created" }));
            let (first, second) = tokio::join!(first_request.send(), second_request.send());
            let first = first.expect("first concurrent request failed");
            let second = second.expect("second concurrent request failed");
            assert!(
                (first.status() == StatusCode::ACCEPTED && second.status() == StatusCode::OK)
                    || (first.status() == StatusCode::OK
                        && second.status() == StatusCode::ACCEPTED)
            );
            let first: AcceptedResponse = first.json().await.expect("invalid first response");
            let second: AcceptedResponse = second.json().await.expect("invalid second response");
            assert_eq!(first.id, second.id);
            assert_eq!(first.status, "queued");
            assert_eq!(second.status, "queued");
            let original_id = first.id;

            let traced_event = receiver.try_recv().expect("accepted event was not queued");
            assert_eq!(traced_event.event.id(), original_id);
            assert_eq!(traced_event.event.topic(), "invoice.created");
            assert!(matches!(receiver.try_recv(), Err(TryRecvError::Empty)));

            // Stop HTTP first so that it releases its StorageHandle clone.
            drop(client);
            server.shutdown().await;
            drop(storage);
            writer_handle.await.expect("storage writer panicked");
            drop(receiver);

            let content = tokio::fs::read_to_string(&path)
                .await
                .expect("failed to read journal before restart");
            let records: Vec<JournalRecord> = content
                .lines()
                .map(|line| serde_json::from_str(line).expect("invalid JSONL record"))
                .collect();
            assert_eq!(
                records,
                vec![JournalRecord::Accepted {
                    id: original_id,
                    topic: "invoice.created".to_owned(),
                    idempotency_key: Some("request-42".to_owned()),
                }]
            );

            // Build the second server entirely from the recovered journal state.
            let recovered = recover(&path).await.expect("failed to recover journal");
            let event_index = Arc::new(Mutex::new(recovered.event_index));
            let (storage, writer_handle) =
                StorageWriter::start_writer(&path, Arc::clone(&event_index))
                    .await
                    .expect("failed to restart storage writer");
            let (sender, mut receiver) = mpsc::channel::<TracedEvent>(8);
            for event in recovered.events {
                let context = tracing::Span::current().context();
                let traced_event = TracedEvent::new(context, event);
                sender
                    .try_send(traced_event)
                    .expect("failed to queue recovered event");
            }
            let state = ApiState::new(
                sender,
                storage.clone(),
                Arc::new(AtomicU64::new(recovered.next_id)),
                event_index,
                Arc::new(SpoolMetrics::new(&global::meter("spool"))),
            );
            let mut server = TestServer::start(router(test_auth_state(), state)).await;
            server.endpoint.set_path("/events");
            let client = reqwest::Client::new();
            let response = client
                .post(server.endpoint.clone())
                .bearer_auth(TEST_TOKEN)
                .header("Idempotency-Key", "request-42")
                .json(&serde_json::json!({ "topic": "invoice.created" }))
                .send()
                .await
                .expect("acceptance request after restart failed");
            assert_eq!(response.status(), StatusCode::OK);
            let accepted: AcceptedResponse =
                response.json().await.expect("invalid replay response");
            assert_eq!(accepted.id, original_id);
            assert_eq!(accepted.status, "queued");

            // Recovery queues the original event once; the HTTP replay adds nothing.
            let traced_event = receiver.try_recv().expect("recovered event was not queued");
            assert_eq!(traced_event.event.id(), original_id);
            assert_eq!(traced_event.event.topic(), "invoice.created");
            assert!(matches!(receiver.try_recv(), Err(TryRecvError::Empty)));

            drop(client);
            server.shutdown().await;
            drop(storage);
            writer_handle
                .await
                .expect("restarted storage writer panicked");
            assert_eq!(
                tokio::fs::read_to_string(&path)
                    .await
                    .expect("failed to read journal after restart"),
                content
            );
        })
        .await
        .expect("concurrent acceptance and restart test timed out");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn accepted_event_is_persisted() {
        let directory = tempfile::tempdir().expect("failed to create temp directory");
        let path = directory.path().join("events.jsonl");

        timeout(Duration::from_secs(10), async {
            let event_index = Arc::new(Mutex::new(EventIndex::default()));

            let (storage, writer_handle) =
                StorageWriter::start_writer(&path, Arc::clone(&event_index))
                    .await
                    .expect("failed to start storage writer");
            let (sender, mut receiver) = mpsc::channel::<TracedEvent>(1);

            let state = ApiState::new(
                sender,
                storage.clone(),
                Arc::new(AtomicU64::new(1)),
                Arc::clone(&event_index),
                Arc::new(SpoolMetrics::new(&global::meter("spool"))),
            );
            let mut server = TestServer::start(router(test_auth_state(), state)).await;
            server.endpoint.set_path("/events");
            let client = reqwest::Client::new();

            let response = client
                .post(server.endpoint.clone())
                .bearer_auth(TEST_TOKEN)
                .json(&serde_json::json!({ "topic": "invoice.created" }))
                .send()
                .await
                .expect("API request failed");
            let status = response.status();

            // Read before consuming the response body or stopping the writer.
            let content = tokio::fs::read_to_string(&path)
                .await
                .expect("failed to read journal after HTTP response");
            let accepted = response
                .json::<AcceptedResponse>()
                .await
                .expect("API response did not contain a valid event ID");
            let traced_event = receiver
                .recv()
                .await
                .expect("accepted event was not queued");

            drop(client);
            server.shutdown().await;
            drop(storage);
            writer_handle.await.expect("storage writer panicked");

            assert_eq!(status, StatusCode::ACCEPTED);
            assert_eq!(accepted.status, "queued");
            let records: Vec<JournalRecord> = content
                .lines()
                .map(|line| serde_json::from_str(line).expect("invalid JSONL record"))
                .collect();
            assert_eq!(
                records,
                vec![JournalRecord::Accepted {
                    id: accepted.id,
                    topic: "invoice.created".to_owned(),
                    idempotency_key: None
                }]
            );
            assert_eq!(traced_event.event.id(), accepted.id);
            assert_eq!(traced_event.event.topic(), "invoice.created");
        })
        .await
        .expect("persisted acceptance test timed out");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn full_queue_does_not_persist_event() {
        let directory = tempfile::tempdir().expect("failed to create temp directory");
        let path = directory.path().join("events.jsonl");

        let event_index = Arc::new(Mutex::new(EventIndex::default()));

        timeout(Duration::from_secs(10), async {
            let (storage, writer_handle) = StorageWriter::start_writer(&path, event_index)
                .await
                .expect("failed to start storage writer");
            let (sender, mut receiver) = mpsc::channel::<TracedEvent>(1);
            sender
                .try_send(TracedEvent::new(
                    tracing::Span::current().context(),
                    Event::new(42, "existing.event"),
                ))
                .expect("failed to fill event queue");

            let event_index = Arc::new(Mutex::new(EventIndex::default()));

            let state = ApiState::new(
                sender.clone(),
                storage.clone(),
                Arc::new(AtomicU64::new(1)),
                event_index,
                Arc::new(SpoolMetrics::new(&global::meter("spool"))),
            );
            let mut server = TestServer::start(router(test_auth_state(), state)).await;
            server.endpoint.set_path("/events");
            let client = reqwest::Client::new();

            let response = client
                .post(server.endpoint.clone())
                .bearer_auth(TEST_TOKEN)
                .json(&serde_json::json!({ "topic": "invoice.created" }))
                .send()
                .await
                .expect("API request failed");
            let status = response.status();
            drop(response);
            let content = tokio::fs::read_to_string(&path)
                .await
                .expect("failed to read journal after rejected request");
            let existing_traced_event = receiver.try_recv().expect("existing queue entry was lost");
            let remaining = receiver.try_recv();

            drop(client);
            server.shutdown().await;
            drop(storage);
            writer_handle.await.expect("storage writer panicked");
            let final_content = tokio::fs::read_to_string(&path)
                .await
                .expect("failed to read journal after writer shutdown");

            assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
            assert!(content.is_empty(), "rejected event was persisted");
            assert!(
                final_content.is_empty(),
                "rejected event was persisted later"
            );
            assert_eq!(existing_traced_event.event.id(), 42);
            assert_eq!(existing_traced_event.event.topic(), "existing.event");
            assert!(matches!(remaining, Err(TryRecvError::Empty)));
            drop(sender);
        })
        .await
        .expect("full queue test timed out");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn unavailable_storage_rejects_event() {
        let directory = tempfile::tempdir().expect("failed to create temp directory");
        let path = directory.path().join("events.jsonl");

        let event_index = Arc::new(Mutex::new(EventIndex::default()));

        timeout(Duration::from_secs(10), async {
            let (storage, writer_handle) = StorageWriter::start_writer(&path, event_index)
                .await
                .expect("failed to start storage writer");
            writer_handle.abort();
            let join_error = writer_handle
                .await
                .expect_err("storage writer should have been cancelled");
            assert!(join_error.is_cancelled());
            let storage_result = storage
                .append(JournalRecord::Accepted {
                    id: 99,
                    topic: "storage.probe".to_owned(),
                    idempotency_key: None,
                })
                .await;
            assert!(matches!(storage_result, Err(StorageError::WriterStopped)));

            let (sender, mut receiver) = mpsc::channel::<TracedEvent>(1);
            assert_eq!(sender.capacity(), 1);

            let event_index = Arc::new(Mutex::new(EventIndex::default()));

            let state = ApiState::new(
                sender.clone(),
                storage.clone(),
                Arc::new(AtomicU64::new(1)),
                event_index,
                Arc::new(SpoolMetrics::new(&global::meter("spool"))),
            );
            let mut server = TestServer::start(router(test_auth_state(), state)).await;
            server.endpoint.set_path("/events");
            let client = reqwest::Client::new();

            let response = client
                .post(server.endpoint.clone())
                .bearer_auth(TEST_TOKEN)
                .json(&serde_json::json!({ "topic": "invoice.created" }))
                .send()
                .await
                .expect("API request failed");
            let status = response.status();
            drop(response);
            let queued = receiver.try_recv();
            let permit = sender
                .try_reserve()
                .expect("failed request did not release its queue reservation");
            drop(permit);
            let content = tokio::fs::read_to_string(&path)
                .await
                .expect("failed to read journal");

            drop(client);
            server.shutdown().await;
            drop(storage);

            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
            assert!(matches!(queued, Err(TryRecvError::Empty)));
            assert!(content.is_empty());
            drop(sender);
        })
        .await
        .expect("unavailable storage test timed out");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn dead_letters_lists_event_failed_by_results_collector() {
        let directory = tempfile::tempdir().expect("failed to create temp directory");
        let path = directory.path().join("events.jsonl");
        let topic = "invoice.created";

        let event_index = Arc::new(Mutex::new(EventIndex::default()));

        timeout(Duration::from_secs(10), async {
            let (storage, writer_handle) =
                StorageWriter::start_writer(&path, Arc::clone(&event_index))
                    .await
                    .expect("failed to start storage writer");
            storage
                .append(JournalRecord::Accepted {
                    id: 42,
                    topic: topic.to_owned(),
                    idempotency_key: None,
                })
                .await
                .expect("failed to persist accepted event");

            assert!(
                event_index
                    .lock()
                    .expect("event index is poisoned")
                    .list_failed()
                    .is_empty()
            );
            let metrics = Arc::new(SpoolMetrics::new(&global::meter("spool")));
            let (results_sender, results_receiver) = mpsc::channel::<DeliveryOutcome>(1);
            let collector_handle = tokio::spawn(collect_results(
                results_receiver,
                storage.clone(),
                Arc::clone(&metrics),
            ));
            results_sender
                .send(Err(DeliveryError::Unavailable {
                    event_id: 42,
                    status: Some(503),
                }))
                .await
                .expect("collector stopped before receiving final failure");
            drop(results_sender);
            // Joining the collector confirms persistence and the live index update.
            let summary = collector_handle
                .await
                .expect("collector task panicked")
                .expect("collector failed");

            let (sender, _receiver) = mpsc::channel::<TracedEvent>(1);
            let state = ApiState::new(
                sender,
                storage.clone(),
                Arc::new(AtomicU64::new(43)),
                event_index,
                Arc::clone(&metrics),
            );
            let mut server = TestServer::start(router(test_auth_state(), state)).await;
            server.endpoint.set_path("/dead-letters");
            let client = reqwest::Client::new();
            let response = client
                .get(server.endpoint.clone())
                .bearer_auth(TEST_TOKEN)
                .send()
                .await
                .expect("dead letter listing request failed");
            let status = response.status();
            let body: serde_json::Value = response
                .json()
                .await
                .expect("dead letter listing is not valid JSON");

            drop(client);
            server.shutdown().await;
            drop(storage);
            writer_handle.await.expect("storage writer panicked");

            assert_eq!(summary.delivered(), 0);
            assert_eq!(summary.failed(), 1);
            assert_eq!(status, StatusCode::OK);
            assert_eq!(body, serde_json::json!([{ "id": 42, "topic": topic }]));
            let content = tokio::fs::read_to_string(&path)
                .await
                .expect("failed to read journal");
            let records: Vec<JournalRecord> = content
                .lines()
                .map(|line| serde_json::from_str(line).expect("invalid JSONL record"))
                .collect();
            assert_eq!(
                records,
                vec![
                    JournalRecord::Accepted {
                        id: 42,
                        topic: topic.to_owned(),
                        idempotency_key: None
                    },
                    JournalRecord::Failed { id: 42 },
                ]
            );
        })
        .await
        .expect("live dead letter listing test timed out");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn redrive_dead_letter_persists_new_event_and_preserves_original() {
        let directory = tempfile::tempdir().expect("failed to create temp directory");
        let path = directory.path().join("events.jsonl");
        let topic = "invoice.created";

        let event_index = Arc::new(Mutex::new(EventIndex::default()));

        timeout(Duration::from_secs(10), async {
            let (storage, writer_handle) =
                StorageWriter::start_writer(&path, Arc::clone(&event_index))
                    .await
                    .expect("failed to start storage writer");
            for record in [
                JournalRecord::Accepted {
                    id: 42,
                    topic: topic.to_owned(),
                    idempotency_key: None,
                },
                JournalRecord::Failed { id: 42 },
            ] {
                storage
                    .append(record)
                    .await
                    .expect("failed to persist original event state");
            }

            {
                let mut index = event_index.lock().expect("dead letter index is poisoned");
                index.record_accepted(42, topic.to_owned(), None);
                index.record_failed(42);
            }

            let (sender, mut receiver) = mpsc::channel::<TracedEvent>(1);
            let state = ApiState::new(
                sender,
                storage.clone(),
                Arc::new(AtomicU64::new(43)),
                Arc::clone(&event_index),
                Arc::new(SpoolMetrics::new(&global::meter("spool"))),
            );
            let mut server = TestServer::start(router(test_auth_state(), state)).await;
            server.endpoint.set_path("/dead-letters/42/redrive");
            let client = reqwest::Client::new();
            let response = client
                .post(server.endpoint.clone())
                .bearer_auth(TEST_TOKEN)
                .send()
                .await
                .expect("redrive request failed");
            let status = response.status();
            // The HTTP response must already imply an acknowledged journal write.
            let journal_after_redrive = tokio::fs::read(&path)
                .await
                .expect("failed to read journal after redrive");
            let accepted: AcceptedResponse = response
                .json()
                .await
                .expect("redrive response did not contain an event ID");
            let traced_event = receiver
                .try_recv()
                .expect("redriven event was not queued before the response");
            let remaining_after_redrive = receiver.try_recv();
            let original_after_redrive = event_index
                .lock()
                .expect("dead letter index is poisoned")
                .get_failed(42);

            server.endpoint.set_path("/dead-letters/999/redrive");
            let response = client
                .post(server.endpoint.clone())
                .bearer_auth(TEST_TOKEN)
                .send()
                .await
                .expect("unknown dead letter request failed");
            let unknown_status = response.status();
            drop(response);
            let journal_after_unknown = tokio::fs::read(&path)
                .await
                .expect("failed to read journal after unknown ID");
            let queued_after_unknown = receiver.try_recv();

            drop(client);
            server.shutdown().await;
            drop(storage);
            writer_handle.await.expect("storage writer panicked");
            let final_journal = tokio::fs::read(&path)
                .await
                .expect("failed to read final journal");

            assert_eq!(status, StatusCode::ACCEPTED);
            assert_eq!(accepted.status, "queued");
            assert_eq!(accepted.id, 43);
            assert_ne!(accepted.id, 42);
            assert_eq!(traced_event.event.id(), accepted.id);
            assert_eq!(traced_event.event.topic(), topic);
            assert!(matches!(remaining_after_redrive, Err(TryRecvError::Empty)));
            let records: Vec<JournalRecord> =
                serde_json::Deserializer::from_slice(&journal_after_redrive)
                    .into_iter::<JournalRecord>()
                    .map(|record| record.expect("invalid journal record"))
                    .collect();
            assert_eq!(
                records,
                vec![
                    JournalRecord::Accepted {
                        id: 42,
                        topic: topic.to_owned(),
                        idempotency_key: None
                    },
                    JournalRecord::Failed { id: 42 },
                    JournalRecord::Accepted {
                        id: accepted.id,
                        topic: topic.to_owned(),
                        idempotency_key: None
                    },
                ]
            );
            let expected_original = DeadLetter {
                id: 42,
                topic: topic.to_owned(),
            };
            assert_eq!(original_after_redrive, Some(expected_original.clone()));
            let index = event_index.lock().expect("dead letter index is poisoned");
            assert_eq!(index.get_failed(42), Some(expected_original.clone()));
            assert_eq!(index.list_failed(), vec![expected_original]);
            assert_eq!(unknown_status, StatusCode::NOT_FOUND);
            assert!(matches!(queued_after_unknown, Err(TryRecvError::Empty)));
            assert_eq!(journal_after_unknown, journal_after_redrive);
            assert_eq!(final_journal, journal_after_redrive);
        })
        .await
        .expect("dead letter redrive test timed out");
    }
}
