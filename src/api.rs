use std::{
    io,
    sync::{Arc, atomic::AtomicU64},
};

use axum::{
    Json, Router,
    extract::State,
    http::StatusCode,
    routing::{get, post},
};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc::{self, error::TrySendError};
use tokio_util::sync::CancellationToken;

use crate::{event::Event, journal::JournalRecord, storage::StorageHandle};

#[derive(Clone)]
struct ApiState {
    sender: mpsc::Sender<Event>,
    storage: StorageHandle,
    next_id: Arc<AtomicU64>,
}

impl ApiState {
    fn new(sender: mpsc::Sender<Event>, storage: StorageHandle, next_id: Arc<AtomicU64>) -> Self {
        Self {
            sender,
            storage,
            next_id,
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
    status: &'static str,
}

impl CreateEventResponse {
    fn queued(id: u64) -> Self {
        Self {
            id,
            status: "queued",
        }
    }
}

async fn liveness() -> &'static str {
    "ok"
}

async fn enqueue_event(
    State(state): State<ApiState>,
    Json(request): Json<CreateEventRequest>,
) -> Result<(StatusCode, Json<CreateEventResponse>), StatusCode> {
    println!("Received topic: {}", request.topic);

    let topic = request.topic.trim();

    if topic.is_empty() || topic.len() > 128 {
        return Err(StatusCode::BAD_REQUEST);
    }

    let permit = state.sender.try_reserve().map_err(|error| match error {
        TrySendError::Full(_) => StatusCode::TOO_MANY_REQUESTS,
        TrySendError::Closed(_) => StatusCode::SERVICE_UNAVAILABLE,
    })?;

    let id = state
        .next_id
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);

    let event = Event::new(id, topic);

    let record = JournalRecord::Accepted {
        id,
        topic: event.topic().to_owned(),
    };

    state
        .storage
        .append(record)
        .await
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;

    permit.send(event);

    Ok((StatusCode::ACCEPTED, Json(CreateEventResponse::queued(id))))
}

fn router(state: ApiState) -> Router {
    Router::new()
        .route("/livez", get(liveness))
        .route("/events", post(enqueue_event))
        .with_state(state)
}

pub(crate) async fn run(
    sender: mpsc::Sender<Event>,
    shutdown: CancellationToken,
    storage: StorageHandle,
    next_id: u64,
) -> Result<(), io::Error> {
    let state = ApiState::new(sender, storage, Arc::new(AtomicU64::new(next_id)));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:3000").await?;
    axum::serve(listener, router(state))
        .with_graceful_shutdown(async move { shutdown.cancelled().await })
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::{sync::mpsc::error::TryRecvError, time::timeout};

    use crate::{
        storage::{StorageError, StorageWriter},
        test_support::TestServer,
    };

    use super::*;

    #[derive(Deserialize)]
    struct AcceptedResponse {
        id: u64,
        status: String,
    }

    #[tokio::test(flavor = "current_thread")]
    async fn accepted_event_is_persisted() {
        let directory = tempfile::tempdir().expect("failed to create temp directory");
        let path = directory.path().join("events.jsonl");

        timeout(Duration::from_secs(10), async {
            let (storage, writer_handle) = StorageWriter::start_writer(&path)
                .await
                .expect("failed to start storage writer");
            let (sender, mut receiver) = mpsc::channel::<Event>(1);
            let state = ApiState::new(sender, storage.clone(), Arc::new(AtomicU64::new(1)));
            let mut server = TestServer::start(router(state)).await;
            server.endpoint.set_path("/events");
            let client = reqwest::Client::new();

            let response = client
                .post(server.endpoint.clone())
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
            let event = receiver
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
                }]
            );
            assert_eq!(event.id(), accepted.id);
            assert_eq!(event.topic(), "invoice.created");
        })
        .await
        .expect("persisted acceptance test timed out");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn full_queue_does_not_persist_event() {
        let directory = tempfile::tempdir().expect("failed to create temp directory");
        let path = directory.path().join("events.jsonl");

        timeout(Duration::from_secs(10), async {
            let (storage, writer_handle) = StorageWriter::start_writer(&path)
                .await
                .expect("failed to start storage writer");
            let (sender, mut receiver) = mpsc::channel::<Event>(1);
            sender
                .try_send(Event::new(42, "existing.event"))
                .expect("failed to fill event queue");
            let state = ApiState::new(sender.clone(), storage.clone(), Arc::new(AtomicU64::new(1)));
            let mut server = TestServer::start(router(state)).await;
            server.endpoint.set_path("/events");
            let client = reqwest::Client::new();

            let response = client
                .post(server.endpoint.clone())
                .json(&serde_json::json!({ "topic": "invoice.created" }))
                .send()
                .await
                .expect("API request failed");
            let status = response.status();
            drop(response);
            let content = tokio::fs::read_to_string(&path)
                .await
                .expect("failed to read journal after rejected request");
            let existing_event = receiver.try_recv().expect("existing queue entry was lost");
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
            assert_eq!(existing_event.id(), 42);
            assert_eq!(existing_event.topic(), "existing.event");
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

        timeout(Duration::from_secs(10), async {
            let (storage, writer_handle) = StorageWriter::start_writer(&path)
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
                })
                .await;
            assert!(matches!(storage_result, Err(StorageError::WriterStopped)));

            let (sender, mut receiver) = mpsc::channel::<Event>(1);
            assert_eq!(sender.capacity(), 1);
            let state = ApiState::new(sender.clone(), storage.clone(), Arc::new(AtomicU64::new(1)));
            let mut server = TestServer::start(router(state)).await;
            server.endpoint.set_path("/events");
            let client = reqwest::Client::new();

            let response = client
                .post(server.endpoint.clone())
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
}
