use std::{
    io,
    sync::{Arc, atomic::AtomicU64},
};

use axum::{
    Json, Router,
    extract::{Path, State},
    http::StatusCode,
    routing::{get, post},
};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc::{self, error::TrySendError};
use tokio_util::sync::CancellationToken;

use crate::{
    dead_letters::{DeadLetter, SharedDeadLetterIndex},
    event::Event,
    journal::JournalRecord,
    storage::StorageHandle,
};

#[derive(Clone)]
struct ApiState {
    sender: mpsc::Sender<Event>,
    storage: StorageHandle,
    next_id: Arc<AtomicU64>,
    dead_letters: SharedDeadLetterIndex,
}

impl ApiState {
    fn new(
        sender: mpsc::Sender<Event>,
        storage: StorageHandle,
        next_id: Arc<AtomicU64>,
        dead_letters: SharedDeadLetterIndex,
    ) -> Self {
        Self {
            sender,
            storage,
            next_id,
            dead_letters,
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
    accept_topic(&state, &request.topic).await
}

async fn list_dead_letters(
    State(state): State<ApiState>,
) -> Result<(StatusCode, Json<Vec<DeadLetter>>), StatusCode> {
    match state.dead_letters.lock() {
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
            .dead_letters
            .lock()
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;

        index.get_failed(id).ok_or(StatusCode::NOT_FOUND)?
    };

    accept_topic(&state, &failed_event.topic).await
}

async fn accept_topic(
    state: &ApiState,
    topic: &str,
) -> Result<(StatusCode, Json<CreateEventResponse>), StatusCode> {
    println!("Received topic: {}", topic);

    let topic = topic.trim();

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

    {
        let mut dead_letters = state
            .dead_letters
            .lock()
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;

        dead_letters.record_accepted(id, topic.to_owned());
    }

    permit.send(event);

    Ok((StatusCode::ACCEPTED, Json(CreateEventResponse::queued(id))))
}

fn router(state: ApiState) -> Router {
    Router::new()
        .route("/livez", get(liveness))
        .route("/events", post(enqueue_event))
        .route("/dead-letters", get(list_dead_letters))
        .route("/dead-letters/{id}/redrive", post(redrive_dead_letter))
        .with_state(state)
}

pub(crate) async fn run(
    sender: mpsc::Sender<Event>,
    shutdown: CancellationToken,
    storage: StorageHandle,
    next_id: u64,
    dead_letters: SharedDeadLetterIndex,
) -> Result<(), io::Error> {
    let state = ApiState::new(
        sender,
        storage,
        Arc::new(AtomicU64::new(next_id)),
        dead_letters,
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:3000").await?;
    axum::serve(listener, router(state))
        .with_graceful_shutdown(async move { shutdown.cancelled().await })
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::{sync::Mutex, time::Duration};

    use tokio::{sync::mpsc::error::TryRecvError, time::timeout};

    use crate::{
        dead_letters::DeadLetterIndex,
        delivery::{DeliveryError, DeliveryOutcome},
        results::collect_results,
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

            let dead_letters = Arc::new(Mutex::new(DeadLetterIndex::default()));

            let state = ApiState::new(
                sender,
                storage.clone(),
                Arc::new(AtomicU64::new(1)),
                dead_letters,
            );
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

            let dead_letters = Arc::new(Mutex::new(DeadLetterIndex::default()));

            let state = ApiState::new(
                sender.clone(),
                storage.clone(),
                Arc::new(AtomicU64::new(1)),
                dead_letters,
            );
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

            let dead_letters = Arc::new(Mutex::new(DeadLetterIndex::default()));

            let state = ApiState::new(
                sender.clone(),
                storage.clone(),
                Arc::new(AtomicU64::new(1)),
                dead_letters,
            );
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

    #[tokio::test(flavor = "current_thread")]
    async fn dead_letters_lists_event_failed_by_results_collector() {
        let directory = tempfile::tempdir().expect("failed to create temp directory");
        let path = directory.path().join("events.jsonl");
        let topic = "invoice.created";

        timeout(Duration::from_secs(10), async {
            let (storage, writer_handle) = StorageWriter::start_writer(&path)
                .await
                .expect("failed to start storage writer");
            storage
                .append(JournalRecord::Accepted {
                    id: 42,
                    topic: topic.to_owned(),
                })
                .await
                .expect("failed to persist accepted event");

            let dead_letters = Arc::new(Mutex::new(DeadLetterIndex::default()));
            {
                let mut index = dead_letters.lock().expect("dead letter index is poisoned");
                index.record_accepted(42, topic.to_owned());
                assert!(index.list_failed().is_empty());
            }

            let (results_sender, results_receiver) = mpsc::channel::<DeliveryOutcome>(1);
            let collector_handle = tokio::spawn(collect_results(
                results_receiver,
                storage.clone(),
                Arc::clone(&dead_letters),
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

            let (sender, _receiver) = mpsc::channel::<Event>(1);
            let state = ApiState::new(
                sender,
                storage.clone(),
                Arc::new(AtomicU64::new(43)),
                dead_letters,
            );
            let mut server = TestServer::start(router(state)).await;
            server.endpoint.set_path("/dead-letters");
            let client = reqwest::Client::new();
            let response = client
                .get(server.endpoint.clone())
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

        timeout(Duration::from_secs(10), async {
            let (storage, writer_handle) = StorageWriter::start_writer(&path)
                .await
                .expect("failed to start storage writer");
            for record in [
                JournalRecord::Accepted {
                    id: 42,
                    topic: topic.to_owned(),
                },
                JournalRecord::Failed { id: 42 },
            ] {
                storage
                    .append(record)
                    .await
                    .expect("failed to persist original event state");
            }
            let dead_letters = Arc::new(Mutex::new(DeadLetterIndex::default()));
            {
                let mut index = dead_letters.lock().expect("dead letter index is poisoned");
                index.record_accepted(42, topic.to_owned());
                index.record_failed(42);
            }

            let (sender, mut receiver) = mpsc::channel::<Event>(1);
            let state = ApiState::new(
                sender,
                storage.clone(),
                Arc::new(AtomicU64::new(43)),
                Arc::clone(&dead_letters),
            );
            let mut server = TestServer::start(router(state)).await;
            server.endpoint.set_path("/dead-letters/42/redrive");
            let client = reqwest::Client::new();
            let response = client
                .post(server.endpoint.clone())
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
            let event = receiver
                .try_recv()
                .expect("redriven event was not queued before the response");
            let remaining_after_redrive = receiver.try_recv();
            let original_after_redrive = dead_letters
                .lock()
                .expect("dead letter index is poisoned")
                .get_failed(42);

            server.endpoint.set_path("/dead-letters/999/redrive");
            let response = client
                .post(server.endpoint.clone())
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
            assert_eq!(event.id(), accepted.id);
            assert_eq!(event.topic(), topic);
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
                    },
                    JournalRecord::Failed { id: 42 },
                    JournalRecord::Accepted {
                        id: accepted.id,
                        topic: topic.to_owned(),
                    },
                ]
            );
            let expected_original = DeadLetter {
                id: 42,
                topic: topic.to_owned(),
            };
            assert_eq!(original_after_redrive, Some(expected_original.clone()));
            let index = dead_letters.lock().expect("dead letter index is poisoned");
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
