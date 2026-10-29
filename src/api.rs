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

use crate::event::Event;

#[derive(Clone)]
struct ApiState {
    sender: mpsc::Sender<Event>,
    next_id: Arc<AtomicU64>,
}

impl ApiState {
    fn new(sender: mpsc::Sender<Event>, next_id: Arc<AtomicU64>) -> Self {
        Self { sender, next_id }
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

    let id = state
        .next_id
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);

    let event = Event::new(id, topic);

    match state.sender.try_send(event) {
        Ok(()) => {
            let response = CreateEventResponse::queued(id);
            Ok((StatusCode::ACCEPTED, Json(response)))
        }
        Err(TrySendError::Full(_)) => Err(StatusCode::TOO_MANY_REQUESTS),
        Err(TrySendError::Closed(_)) => Err(StatusCode::SERVICE_UNAVAILABLE),
    }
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
) -> Result<(), io::Error> {
    let state = ApiState::new(sender, Arc::new(AtomicU64::new(1)));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:3000").await?;
    axum::serve(listener, router(state))
        .with_graceful_shutdown(async move { shutdown.cancelled().await })
        .await?;
    Ok(())
}
