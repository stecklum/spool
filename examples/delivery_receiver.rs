//! Local HTTP receiver for exercising SPOOL's delivery transport.

use std::{io, time::Duration};

use axum::{
    Json, Router,
    body::Bytes,
    http::{HeaderMap, StatusCode},
    routing::post,
};
use serde::Deserialize;

#[derive(Deserialize)]
struct DeliveryRequest {
    id: u64,
    topic: String,
}

async fn receive_delivery(Json(request): Json<DeliveryRequest>) -> StatusCode {
    println!(
        "[Receiver] Event #{} received: {}",
        request.id, request.topic
    );

    demo_status(&request.topic).await
}

async fn receive_webhook(headers: HeaderMap, payload: Bytes) -> StatusCode {
    let Some(subject) = headers
        .get("spool-subject")
        .and_then(|value| value.to_str().ok())
    else {
        return StatusCode::BAD_REQUEST;
    };
    let [Some(message_id), Some(delivery_id), Some(attempt)] =
        ["spool-message-id", "spool-delivery-id", "spool-attempt"]
            .map(|name| headers.get(name)?.to_str().ok()?.parse::<u64>().ok())
    else {
        return StatusCode::BAD_REQUEST;
    };
    println!(
        "[Receiver] Webhook message #{message_id}, delivery #{delivery_id}, attempt {attempt}, {} bytes",
        payload.len()
    );
    demo_status(subject).await
}

async fn demo_status(subject: &str) -> StatusCode {
    match subject {
        "delivery.ok" => StatusCode::NO_CONTENT,
        "delivery.reject" => StatusCode::BAD_REQUEST,
        "delivery.busy" => StatusCode::SERVICE_UNAVAILABLE,
        "delivery.limited" => StatusCode::TOO_MANY_REQUESTS,
        "delivery.slow" => {
            tokio::time::sleep(Duration::from_millis(800)).await;
            StatusCode::NO_CONTENT
        }
        _ => StatusCode::NO_CONTENT,
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
    let app = Router::new()
        .route("/deliver", post(receive_delivery))
        .route("/webhook", post(receive_webhook));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:4000").await?;

    println!("[Receiver] Listening on http://127.0.0.1:4000/deliver");
    println!("[Receiver] Listening on http://127.0.0.1:4000/webhook");

    axum::serve(listener, app).await
}
