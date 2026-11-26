#[cfg(test)]
mod tests;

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

pub(crate) fn delivery_client_builder() -> reqwest::ClientBuilder {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
}

pub(crate) fn inject_delivery_trace_context(request: &mut reqwest::Request) {
    let client_context = tracing::Span::current().context();
    global::get_text_map_propagator(|propagator| {
        propagator.inject_context(&client_context, &mut HeaderInjector(request.headers_mut()));
    });
}

impl HttpTransport {
    pub(crate) fn new(endpoint: reqwest::Url) -> Result<Self, reqwest::Error> {
        let client = delivery_client_builder().build()?;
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

            inject_delivery_trace_context(&mut request);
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
