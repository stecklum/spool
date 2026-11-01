use async_trait::async_trait;
use serde::Serialize;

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
        println!(
            "[Console] Event #{} delivered: {}",
            event.id(),
            event.topic()
        );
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
        let payload = DeliveryPayload::new(event);
        let url = self.endpoint.as_str();

        let response = self.client.post(url).json(&payload).send().await;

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
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "current_thread")]
    async fn console_transport_delivers_event() {
        let event = Event::new(42, "user.created");
        let transport: &dyn DeliveryTransport = &ConsoleTransport;

        let result = transport.deliver(&event).await;

        assert_eq!(result, Ok(DeliveryReceipt::success(42)));
    }
}
