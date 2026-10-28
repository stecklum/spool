use async_trait::async_trait;

use crate::{
    delivery::DeliveryOutcome,
    event::{DeliveryReceipt, Event},
};

#[async_trait]
pub(crate) trait DeliveryTransport: Send + Sync {
    async fn deliver(&self, event: &Event) -> DeliveryOutcome;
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
