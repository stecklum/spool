use async_trait::async_trait;
use opentelemetry::global;
use opentelemetry_http::HeaderInjector;
use serde::Serialize;
use tracing::Instrument;
use tracing_opentelemetry::OpenTelemetrySpanExt;

use crate::{
    delivery::{DeliveryError, DeliveryOutcome},
    event::{DeliveryReceipt, Event},
};

#[async_trait]
pub(crate) trait DeliveryTransport: Send + Sync {
    async fn deliver(&self, event: &Event) -> DeliveryOutcome;
}

#[derive(Serialize)]
struct DeliveryPayload<'a> {
    id: u64,
    topic: &'a str,
}

impl DeliveryPayload<'_> {
    fn new(event: &Event) -> DeliveryPayload<'_> {
        DeliveryPayload {
            id: event.id(),
            topic: event.topic(),
        }
    }
}

#[derive(Debug, Default)]
pub(crate) struct ConsoleTransport;

#[async_trait]
impl DeliveryTransport for ConsoleTransport {
    async fn deliver(&self, event: &Event) -> DeliveryOutcome {
        tracing::debug!(event_id = event.id(), "console delivery completed");
        DeliveryOutcome::Ok(DeliveryReceipt::success(event.id()))
    }
}

pub(crate) struct HttpTransport {
    client: reqwest::Client,
    endpoint: reqwest::Url,
}

impl HttpTransport {
    pub(crate) fn new(endpoint: reqwest::Url) -> Result<Self, reqwest::Error> {
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .build()?;

        Ok(HttpTransport { client, endpoint })
    }
}

#[async_trait]
impl DeliveryTransport for HttpTransport {
    async fn deliver(&self, event: &Event) -> DeliveryOutcome {
        let context = tracing::Span::current().context();
        let span = tracing::info_span!("spool.http_delivery", otel.kind = "client");
        let _ = span.set_parent(context.clone());

        async move {
            let payload = DeliveryPayload::new(event);
            let url = self.endpoint.as_str();

            let mut request = self.client.post(url).json(&payload).build().map_err(|_| {
                DeliveryError::Unavailable {
                    event_id: event.id(),
                    status: None,
                }
            })?;

            let client_context = tracing::Span::current().context();

            global::get_text_map_propagator(|propagator| {
                propagator
                    .inject_context(&client_context, &mut HeaderInjector(request.headers_mut()));
            });

            let response = self.client.execute(request).await;

            match response {
                Ok(response) => {
                    let status = response.status();

                    if status.is_success() {
                        DeliveryOutcome::Ok(DeliveryReceipt::success(event.id()))
                    } else if status == reqwest::StatusCode::REQUEST_TIMEOUT
                        || status == reqwest::StatusCode::TOO_MANY_REQUESTS
                        || status.is_server_error()
                    {
                        DeliveryOutcome::Err(DeliveryError::Unavailable {
                            event_id: event.id(),
                            status: Some(status.as_u16()),
                        })
                    } else {
                        DeliveryOutcome::Err(DeliveryError::Rejected {
                            event_id: event.id(),
                            status: status.as_u16(),
                        })
                    }
                }
                Err(_) => DeliveryOutcome::Err(DeliveryError::Unavailable {
                    event_id: event.id(),
                    status: None,
                }),
            }
        }
        .instrument(span)
        .await
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use axum::{Json, Router, extract::State, http::StatusCode, routing::post};
    use serde::Deserialize;
    use tokio::{net::TcpListener, sync::mpsc, time::timeout};

    use crate::test_support::TestServer;

    use super::*;

    #[derive(Debug, Deserialize, PartialEq, Eq)]
    struct CapturedEvent {
        id: u64,
        topic: String,
    }

    #[tokio::test(flavor = "current_thread")]
    async fn console_transport_delivers_event() {
        let event = Event::new(42, "user.created");
        let transport: &dyn DeliveryTransport = &ConsoleTransport;

        let result = transport.deliver(&event).await;

        assert_eq!(result, Ok(DeliveryReceipt::success(42)));
    }

    #[tokio::test]
    async fn http_transport_delivers_event() {
        let (observed_tx, mut observed_rx) = mpsc::channel::<CapturedEvent>(4);
        let router = Router::new()
            .route(
                "/deliver",
                post(
                    |State(sender): State<mpsc::Sender<CapturedEvent>>,
                     Json(event): Json<CapturedEvent>| async move {
                        sender
                            .send(event)
                            .await
                            .expect("observation channel closed");
                        StatusCode::NO_CONTENT
                    },
                ),
            )
            .with_state(observed_tx);
        let server = TestServer::start(router).await;
        let transport = HttpTransport::new(server.endpoint.clone()).unwrap();
        let event = Event::new(42, "invoice.created");

        let result = timeout(Duration::from_secs(5), transport.deliver(&event))
            .await
            .expect("HTTP delivery did not finish");
        let captured = timeout(Duration::from_secs(5), observed_rx.recv())
            .await
            .expect("test server did not report the request")
            .expect("observation channel closed without a request");

        drop(transport);
        timeout(Duration::from_secs(5), server.shutdown())
            .await
            .expect("test server did not shut down");

        assert_eq!(result, Ok(DeliveryReceipt::success(42)));
        assert_eq!(
            captured,
            CapturedEvent {
                id: 42,
                topic: "invoice.created".to_owned(),
            }
        );
    }

    #[tokio::test]
    async fn http_transport_rejects_bad_request() {
        let router = Router::new().route("/deliver", post(async || StatusCode::BAD_REQUEST));
        let server = TestServer::start(router).await;
        let transport = HttpTransport::new(server.endpoint.clone()).unwrap();
        let event = Event::new(42, "invoice.created");

        let result = timeout(Duration::from_secs(5), transport.deliver(&event))
            .await
            .expect("HTTP delivery did not finish");

        drop(transport);
        timeout(Duration::from_secs(5), server.shutdown())
            .await
            .expect("test server did not shut down");

        assert_eq!(
            result,
            Err(DeliveryError::Rejected {
                event_id: 42,
                status: 400,
            })
        );
        assert!(
            !result
                .expect_err("delivery should be rejected")
                .is_retryable()
        );
    }

    #[tokio::test]
    async fn http_transport_classifies_server_error() {
        let router =
            Router::new().route("/deliver", post(async || StatusCode::INTERNAL_SERVER_ERROR));
        let server = TestServer::start(router).await;
        let transport = HttpTransport::new(server.endpoint.clone()).unwrap();
        let event = Event::new(42, "invoice.created");

        let result = timeout(Duration::from_secs(5), transport.deliver(&event))
            .await
            .expect("HTTP delivery did not finish");

        drop(transport);
        timeout(Duration::from_secs(5), server.shutdown())
            .await
            .expect("test server did not shut down");

        assert_eq!(
            result,
            Err(DeliveryError::Unavailable {
                event_id: 42,
                status: Some(500),
            })
        );
        assert!(result.expect_err("delivery should fail").is_retryable());
    }

    #[tokio::test]
    async fn http_transport_handles_connection_failure() {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("failed to bind TCP test server");
        let address = listener.local_addr().unwrap();
        let endpoint = reqwest::Url::parse(&format!("http://{address}/deliver")).unwrap();
        let handle = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.expect("TCP accept failed");
            drop(socket);
        });
        let transport = HttpTransport::new(endpoint).unwrap();
        let event = Event::new(42, "invoice.created");

        let result = timeout(Duration::from_secs(5), transport.deliver(&event))
            .await
            .expect("HTTP delivery did not finish");
        drop(transport);
        timeout(Duration::from_secs(5), handle)
            .await
            .expect("TCP test server did not finish")
            .expect("TCP test server panicked");

        assert_eq!(
            result,
            Err(DeliveryError::Unavailable {
                event_id: 42,
                status: None,
            })
        );
        assert!(result.expect_err("delivery should fail").is_retryable());
    }
}
