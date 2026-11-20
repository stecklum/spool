use axum::{Router, extract::State, http::StatusCode, routing::post};
use tokio::sync::mpsc;

use crate::{test_support::TestServer, transport::HttpTransport};

use super::*;

#[tokio::test]
async fn slow_http_delivery_times_out() {
    let (started_tx, mut started_rx) = mpsc::channel::<()>(1);
    let router = Router::new()
        .route(
            "/deliver",
            post(|State(started): State<mpsc::Sender<()>>| async move {
                started.send(()).await.expect("observation channel closed");
                tokio::time::sleep(Duration::from_millis(800)).await;
                StatusCode::NO_CONTENT
            }),
        )
        .with_state(started_tx);
    let server = TestServer::start(router).await;
    let transport = HttpTransport::new(server.endpoint.clone()).unwrap();
    let event = Event::new(42, "invoice.created");

    let result = timeout(
        Duration::from_secs(5),
        attempt_with_timeout(&transport, &event),
    )
    .await
    .expect("delivery attempt did not finish");
    let request_started = timeout(Duration::from_secs(5), started_rx.recv())
        .await
        .expect("test server did not observe a request");

    drop(transport);
    timeout(Duration::from_secs(5), server.shutdown())
        .await
        .expect("test server did not shut down");

    assert_eq!(request_started, Some(()));
    assert_eq!(result, Err(DeliveryError::TimedOut { event_id: 42 }));
}
