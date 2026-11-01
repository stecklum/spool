//! Local HTTP receiver for exercising SPOOL's delivery transport.

use std::{io, time::Duration};

use axum::{Json, Router, http::StatusCode, routing::post};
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

    match request.topic.as_str() {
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
    let app = Router::new().route("/deliver", post(receive_delivery));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:4000").await?;

    println!("[Receiver] Listening on http://127.0.0.1:4000/deliver");

    axum::serve(listener, app).await
}
