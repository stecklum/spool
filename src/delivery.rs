use std::time::Duration;

use tokio::time::timeout;

use crate::{
    event::{DeliveryReceipt, Event},
    transport::DeliveryTransport,
};

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum DeliveryError {
    TimedOut { event_id: u64 },
}

impl DeliveryError {
    pub(crate) fn is_retryable(&self) -> bool {
        matches!(self, Self::TimedOut { .. })
    }
}

impl std::error::Error for DeliveryError {}

impl std::fmt::Display for DeliveryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DeliveryError::TimedOut { event_id } => {
                write!(f, "timeout while processing event #{event_id}")
            }
        }
    }
}

pub(crate) type DeliveryOutcome = Result<DeliveryReceipt, DeliveryError>;

const ATTEMPT_TIMEOUT: Duration = Duration::from_millis(500);

pub(crate) async fn attempt_with_timeout(
    transport: &dyn DeliveryTransport,
    event: &Event,
) -> DeliveryOutcome {
    timeout(ATTEMPT_TIMEOUT, transport.deliver(event))
        .await
        .map_err(|_| DeliveryError::TimedOut {
            event_id: (event.id()),
        })
        .and_then(|result| result)
}
