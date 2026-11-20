#[cfg(test)]
mod tests;

use std::sync::Arc;

use tokio::sync::mpsc;

use crate::{
    delivery::DeliveryOutcome,
    journal::JournalRecord,
    metrics::{ErrorClass, SpoolMetrics},
    storage::{StorageError, StorageHandle},
};

#[derive(Debug)]
pub(crate) enum CollectorError {
    Storage(StorageError),
}

impl std::fmt::Display for CollectorError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Storage(_) => {
                write!(f, "failed to persist delivery result")
            }
        }
    }
}

impl std::error::Error for CollectorError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Storage(error) => Some(error),
        }
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct DeliverySummary {
    delivered: usize,
    failed: usize,
}

impl DeliverySummary {
    pub(crate) fn delivered(&self) -> usize {
        self.delivered
    }

    pub(crate) fn failed(&self) -> usize {
        self.failed
    }
}

pub(crate) struct ResultsCollector {
    receiver: mpsc::Receiver<DeliveryOutcome>,
    storage: StorageHandle,
    metrics: Arc<SpoolMetrics>,
}

impl ResultsCollector {
    pub(crate) fn new(
        receiver: mpsc::Receiver<DeliveryOutcome>,
        storage: StorageHandle,
        metrics: Arc<SpoolMetrics>,
    ) -> Self {
        Self {
            receiver,
            storage,
            metrics,
        }
    }

    pub(crate) async fn collect_results(mut self) -> Result<DeliverySummary, CollectorError> {
        let mut summary = DeliverySummary::default();

        while let Some(outcome) = self.receiver.recv().await {
            let record = match &outcome {
                Ok(receipt) => JournalRecord::Delivered {
                    id: receipt.event_id(),
                },
                Err(error) => JournalRecord::Failed {
                    id: error.event_id(),
                },
            };

            self.storage
                .append(record)
                .await
                .map_err(CollectorError::Storage)?;

            match outcome {
                Ok(receipt) => {
                    summary.delivered += 1;
                    tracing::info!(
                        event_id = receipt.event_id(),
                        outcome = "delivered",
                        "delivery finalized"
                    );
                    self.metrics
                        .record_finalized(crate::metrics::Outcome::Delivered, None);
                }
                Err(error) => {
                    summary.failed += 1;
                    tracing::error!(
                        event_id = error.event_id(),
                        outcome = "failed",
                        error = %error,
                        "delivery finalized"
                    );
                    self.metrics.record_finalized(
                        crate::metrics::Outcome::Failed,
                        Some(ErrorClass::from_error(&error)),
                    );
                }
            }
        }

        Ok(summary)
    }
}
