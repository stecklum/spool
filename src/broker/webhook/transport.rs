use std::{fmt, time::Duration};

use opentelemetry::global;
use opentelemetry_http::HeaderInjector;
use reqwest::{StatusCode, header::CONTENT_TYPE};
use tracing::Instrument;

use tracing_opentelemetry::OpenTelemetrySpanExt;

use crate::broker::delivery::LeasedDelivery;

use super::idempotency_key;

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum WebhookError {
    ClientBuild,
    RequestBuild,
    Network,
    Timeout,
}

impl fmt::Display for WebhookError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::ClientBuild => "failed to build webhook client",
            Self::RequestBuild => "failed to build webhook request",
            Self::Network => "webhook network or protocol error",
            Self::Timeout => "webhook attempt timed out",
        })
    }
}

impl std::error::Error for WebhookError {}

pub(crate) struct WebhookTransport {
    client: reqwest::Client,
    endpoint: reqwest::Url,
}

impl WebhookTransport {
    pub(super) fn new(endpoint: reqwest::Url) -> Result<Self, WebhookError> {
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .no_proxy()
            .build()
            .map_err(|_| WebhookError::ClientBuild)?;
        Ok(Self { client, endpoint })
    }

    pub(crate) async fn deliver(
        &self,
        delivery: &LeasedDelivery,
        timeout: Duration,
    ) -> Result<StatusCode, WebhookError> {
        let span = tracing::info_span!("spool.webhook.http", otel.kind = "client");
        async {
            let stored = delivery.message();
            let message = stored.message();
            let mut request = self
                .client
                .post(self.endpoint.clone())
                .header(CONTENT_TYPE, message.content_type().to_string())
                .header("spool-namespace", delivery.namespace().as_str())
                .header("spool-message-id", stored.id().as_u64().to_string())
                .header("spool-delivery-id", delivery.id().as_u64().to_string())
                .header("spool-subject", message.subject().as_str())
                .header("spool-attempt", delivery.attempt_count().get().to_string())
                .header("idempotency-key", idempotency_key(delivery))
                .body(message.payload().clone())
                .build()
                .map_err(|_| WebhookError::RequestBuild)?;
            inject_trace_context(&mut request);
            match tokio::time::timeout(timeout, self.client.execute(request)).await {
                Ok(Ok(response)) => Ok(response.status()),
                Ok(Err(error)) if error.is_timeout() => Err(WebhookError::Timeout),
                Ok(Err(_)) => Err(WebhookError::Network),
                Err(_) => Err(WebhookError::Timeout),
            }
        }
        .instrument(span)
        .await
    }
}

fn inject_trace_context(request: &mut reqwest::Request) {
    let client_context = tracing::Span::current().context();
    global::get_text_map_propagator(|propagator| {
        propagator.inject_context(&client_context, &mut HeaderInjector(request.headers_mut()));
    });
}
