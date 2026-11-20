#[cfg(test)]
mod tests;

use std::time::Duration;

use tokio::time::timeout;

use crate::{
    event::{DeliveryReceipt, Event},
    transport::DeliveryTransport,
};

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum DeliveryError {
    TimedOut { event_id: u64 },
    Rejected { event_id: u64, status: u16 },
    Unavailable { event_id: u64, status: Option<u16> },
}

impl DeliveryError {
    pub(crate) fn event_id(&self) -> u64 {
        match self {
            Self::TimedOut { event_id }
            | Self::Rejected { event_id, .. }
            | Self::Unavailable { event_id, .. } => *event_id,
        }
    }

    pub(crate) fn is_retryable(&self) -> bool {
        matches!(self, Self::TimedOut { .. } | Self::Unavailable { .. })
    }
}

impl std::error::Error for DeliveryError {}

impl std::fmt::Display for DeliveryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::TimedOut { event_id } => {
                write!(f, "event #{event_id} timed out")
            }
            Self::Rejected { event_id, status } => {
                write!(f, "event #{event_id} rejected by receiver (HTTP {status})")
            }
            Self::Unavailable {
                event_id,
                status: Some(status),
            } => {
                write!(
                    f,
                    "event #{event_id} temporarily unavailable (HTTP {status})"
                )
            }
            Self::Unavailable {
                event_id,
                status: None,
            } => {
                write!(f, "event #{event_id} delivery failed: no HTTP response")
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
