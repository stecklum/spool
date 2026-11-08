use tokio::sync::mpsc;

use crate::{
    dead_letters::SharedDeadLetterIndex,
    delivery::DeliveryOutcome,
    journal::JournalRecord,
    storage::{StorageError, StorageHandle},
};

#[derive(Debug)]
pub(crate) enum CollectorError {
    Storage(StorageError),
    DeadLetterIndexPoisoned,
}

impl std::fmt::Display for CollectorError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Storage(_) => {
                write!(f, "failed to persist delivery result")
            }
            Self::DeadLetterIndexPoisoned => {
                write!(f, "dead letter index mutex is poisoned")
            }
        }
    }
}

impl std::error::Error for CollectorError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Storage(error) => Some(error),
            Self::DeadLetterIndexPoisoned => None,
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

pub(crate) async fn collect_results(
    mut receiver: mpsc::Receiver<DeliveryOutcome>,
    storage: StorageHandle,
    dead_letters: SharedDeadLetterIndex,
) -> Result<DeliverySummary, CollectorError> {
    let mut summary = DeliverySummary::default();

    while let Some(outcome) = receiver.recv().await {
        let record = match &outcome {
            Ok(receipt) => JournalRecord::Delivered {
                id: receipt.event_id(),
            },
            Err(error) => JournalRecord::Failed {
                id: error.event_id(),
            },
        };

        storage
            .append(record)
            .await
            .map_err(CollectorError::Storage)?;

        match outcome {
            Ok(receipt) => {
                summary.delivered += 1;

                {
                    let mut index = dead_letters
                        .lock()
                        .map_err(|_| CollectorError::DeadLetterIndexPoisoned)?;

                    index.record_delivered(receipt.event_id());
                }

                println!("[DELIVERED] #{:02}", receipt.event_id())
            }
            Err(error) => {
                summary.failed += 1;

                {
                    let mut index = dead_letters
                        .lock()
                        .map_err(|_| CollectorError::DeadLetterIndexPoisoned)?;

                    index.record_failed(error.event_id());
                }

                eprintln!("[FAILED]    {}", error)
            }
        }
    }

    Ok(summary)
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{Arc, Mutex},
        time::Duration,
    };

    use tokio::{sync::mpsc, time::timeout};

    use crate::{
        dead_letters::DeadLetterIndex,
        delivery::{DeliveryError, DeliveryOutcome},
        event::DeliveryReceipt,
        journal::{JournalRecord, recover},
        results::{CollectorError, DeliverySummary, collect_results},
        storage::{StorageError, StorageWriter},
    };

    async fn collect_with_storage(receiver: mpsc::Receiver<DeliveryOutcome>) -> DeliverySummary {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("events.jsonl");

        timeout(Duration::from_secs(10), async {
            let (storage, writer_handle) = StorageWriter::start_writer(&path).await.unwrap();
            let dead_letters = Arc::new(Mutex::new(DeadLetterIndex::default()));
            let result = collect_results(receiver, storage, dead_letters).await;
            writer_handle.await.expect("storage writer panicked");
            result.expect("collector failed to persist results")
        })
        .await
        .expect("collector or storage writer did not finish")
    }

    #[tokio::test(flavor = "current_thread")]
    async fn collect_results_returns_zero_counts_for_empty_channel() {
        let (sender, receiver) = mpsc::channel::<DeliveryOutcome>(1);
        drop(sender);

        let summary = collect_with_storage(receiver).await;

        assert_eq!(summary.delivered(), 0);
        assert_eq!(summary.failed(), 0);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn collect_results_counts_all_buffered_outcomes_after_sender_closes() {
        let (sender, receiver) = mpsc::channel::<DeliveryOutcome>(5);
        for outcome in [
            Ok(DeliveryReceipt::success(1)),
            Err(DeliveryError::TimedOut { event_id: 2 }),
            Ok(DeliveryReceipt::success(3)),
            Ok(DeliveryReceipt::success(4)),
            Err(DeliveryError::TimedOut { event_id: 5 }),
        ] {
            sender.send(outcome).await.unwrap();
        }
        drop(sender);

        let summary = collect_with_storage(receiver).await;

        assert_eq!(summary.delivered(), 3);
        assert_eq!(summary.failed(), 2);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn collect_results_counts_success_and_failure() {
        let (sender, receiver) = mpsc::channel::<DeliveryOutcome>(4);

        sender.send(Ok(DeliveryReceipt::success(1))).await.unwrap();
        sender
            .send(Err(DeliveryError::TimedOut { event_id: 2 }))
            .await
            .unwrap();

        drop(sender);

        let summary = collect_with_storage(receiver).await;

        assert_eq!(summary.delivered(), 1);
        assert_eq!(summary.failed(), 1)
    }

    #[tokio::test(flavor = "current_thread")]
    async fn collector_persists_final_results() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("events.jsonl");

        timeout(Duration::from_secs(10), async {
            let (storage, writer_handle) = StorageWriter::start_writer(&path).await.unwrap();
            let accepted = [(7, "invoice.created"), (2, "payment.received")];
            for (id, topic) in accepted {
                // Accepted records precede the final outcomes, just as in the API.
                storage
                    .append(JournalRecord::Accepted {
                        id,
                        topic: topic.to_owned(),
                    })
                    .await
                    .unwrap();
            }

            let (sender, receiver) = mpsc::channel::<DeliveryOutcome>(2);
            let dead_letters = Arc::new(Mutex::new(DeadLetterIndex::default()));
            let collector_handle = tokio::spawn(collect_results(receiver, storage, dead_letters));
            sender.send(Ok(DeliveryReceipt::success(7))).await.unwrap();
            sender
                .send(Err(DeliveryError::Rejected {
                    event_id: 2,
                    status: 400,
                }))
                .await
                .unwrap();
            drop(sender);

            let collector_result = collector_handle.await;
            let writer_result = writer_handle.await;
            let summary = collector_result.unwrap().unwrap();
            writer_result.unwrap();

            assert_eq!(summary.delivered(), 1);
            assert_eq!(summary.failed(), 1);
            let content = tokio::fs::read_to_string(&path).await.unwrap();
            assert!(content.ends_with('\n'));
            let records: Vec<JournalRecord> = content
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect();
            let mut expected: Vec<_> = accepted
                .into_iter()
                .map(|(id, topic)| JournalRecord::Accepted {
                    id,
                    topic: topic.to_owned(),
                })
                .collect();
            expected.push(JournalRecord::Delivered { id: 7 });
            expected.push(JournalRecord::Failed { id: 2 });
            assert_eq!(records, expected);

            let recovered = recover(&path).await.unwrap();
            assert!(recovered.events.is_empty());
            assert_eq!(recovered.next_id, 8);
        })
        .await
        .expect("collector persistence test timed out");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn collector_returns_storage_error_when_writer_stops() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("events.jsonl");
        let (storage, writer_handle) = StorageWriter::start_writer(&path).await.unwrap();
        writer_handle.abort();
        assert!(writer_handle.await.unwrap_err().is_cancelled());

        let (sender, receiver) = mpsc::channel::<DeliveryOutcome>(2);
        sender.send(Ok(DeliveryReceipt::success(7))).await.unwrap();
        sender
            .send(Err(DeliveryError::TimedOut { event_id: 2 }))
            .await
            .unwrap();

        let dead_letters = Arc::new(Mutex::new(DeadLetterIndex::default()));

        // Keep the sender open: a storage error must stop the collector immediately.
        let result = timeout(
            Duration::from_secs(10),
            collect_results(receiver, storage, dead_letters),
        )
        .await
        .expect("collector ignored the storage error");

        assert!(matches!(
            result,
            Err(CollectorError::Storage(StorageError::WriterStopped))
        ));
        assert!(sender.is_closed());
        assert!(tokio::fs::read(&path).await.unwrap().is_empty());
    }
}
