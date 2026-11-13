use std::fmt::Display;

use tokio::sync::{mpsc, oneshot};

use crate::{
    event_index::SharedEventIndex,
    journal::{FileJournal, JournalError, JournalRecord},
};

enum StorageCommand {
    Append {
        record: JournalRecord,
        response: oneshot::Sender<Result<(), StorageError>>,
    },
    AcceptEvent {
        id: u64,
        topic: String,
        key: Option<String>,
        response: oneshot::Sender<Result<AcceptDecision, StorageError>>,
    },
}

pub(crate) enum AcceptDecision {
    Created { id: u64 },
    Existing { id: u64 },
    Conflict,
}

#[derive(Debug)]
pub(crate) enum StorageError {
    Journal(JournalError),
    EventIndexPoisoned,
    WriterStopped,
}

impl std::error::Error for StorageError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Journal(error) => Some(error),
            Self::EventIndexPoisoned | Self::WriterStopped => None,
        }
    }
}

impl Display for StorageError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StorageError::Journal(err) => write!(f, "journal error: {}", err),
            StorageError::EventIndexPoisoned => write!(f, "event index mutex is poisoned"),
            StorageError::WriterStopped => write!(f, "storage writer stopped unexpectedly"),
        }
    }
}

#[derive(Clone)]
pub(crate) struct StorageHandle {
    sender: mpsc::Sender<StorageCommand>,
}

impl StorageHandle {
    pub(crate) async fn append(&self, record: JournalRecord) -> Result<(), StorageError> {
        let (response_tx, response_rx) = oneshot::channel::<Result<(), StorageError>>();

        let command = StorageCommand::Append {
            record,
            response: response_tx,
        };

        self.sender
            .send(command)
            .await
            .map_err(|_| StorageError::WriterStopped)?;

        response_rx.await.map_err(|_| StorageError::WriterStopped)?
    }

    pub(crate) async fn accept_event(
        &self,
        id: u64,
        topic: String,
        key: Option<String>,
    ) -> Result<AcceptDecision, StorageError> {
        let (response_tx, response_rx) = oneshot::channel::<Result<AcceptDecision, StorageError>>();

        let command = StorageCommand::AcceptEvent {
            id,
            topic,
            key,
            response: response_tx,
        };

        self.sender
            .send(command)
            .await
            .map_err(|_| StorageError::WriterStopped)?;

        response_rx.await.map_err(|_| StorageError::WriterStopped)?
    }
}

pub(crate) struct StorageWriter {
    journal: FileJournal,
    index: SharedEventIndex,
    receiver: mpsc::Receiver<StorageCommand>,
}

impl StorageWriter {
    pub(crate) async fn start_writer(
        path: impl AsRef<std::path::Path>,
        index: SharedEventIndex,
    ) -> std::io::Result<(StorageHandle, tokio::task::JoinHandle<()>)> {
        let journal = FileJournal::open(path).await.inspect_err(|error| {
            tracing::error!(operation = "journal_open", error = %error, "failed to open journal");
        })?;
        let (sender, receiver) = mpsc::channel::<StorageCommand>(16);
        let writer = Self {
            journal,
            index,
            receiver,
        };
        let writer_handle = tokio::spawn(async move { writer.run().await });
        let storage_handle = StorageHandle { sender };
        Ok((storage_handle, writer_handle))
    }

    async fn run(mut self) {
        while let Some(command) = self.receiver.recv().await {
            match command {
                StorageCommand::Append { record, response } => {
                    let (event_id, record_type) = match &record {
                        JournalRecord::Accepted { id, .. } => (*id, "accepted"),
                        JournalRecord::Delivered { id } => (*id, "delivered"),
                        JournalRecord::Failed { id } => (*id, "failed"),
                        JournalRecord::RetryScheduled { id, .. } => (*id, "retry_scheduled"),
                    };
                    let result = self
                        .journal
                        .append(&record)
                        .await
                        .map_err(StorageError::Journal)
                        .and_then(|()| self.update_index(record));

                    let failed = result.is_err();

                    match &result {
                        Ok(()) => tracing::debug!(
                            event_id,
                            record_type,
                            operation = "journal_append",
                            "journal command committed"
                        ),
                        Err(error) => tracing::error!(
                            event_id,
                            record_type,
                            operation = "journal_append",
                            error = %error,
                            "journal command failed; storage actor stopping"
                        ),
                    }

                    let _ = response.send(result);

                    if failed {
                        break;
                    }
                }
                StorageCommand::AcceptEvent {
                    id,
                    topic,
                    key,
                    response,
                } => {
                    let result = self.process_accept(id, topic, key).await;

                    let failed = result.is_err();

                    match &result {
                        Ok(AcceptDecision::Created { id }) => tracing::debug!(
                            event_id = id,
                            record_type = "accepted",
                            operation = "accept_event",
                            "journal command committed"
                        ),
                        Ok(AcceptDecision::Existing { id }) => tracing::debug!(
                            event_id = id,
                            operation = "accept_event",
                            "existing event reused without journal append"
                        ),
                        Ok(AcceptDecision::Conflict) => tracing::debug!(
                            event_id = id,
                            operation = "accept_event",
                            "event acceptance conflict"
                        ),
                        Err(error) => tracing::error!(
                            event_id = id,
                            record_type = "accepted",
                            operation = "accept_event",
                            error = %error,
                            "journal command failed; storage actor stopping"
                        ),
                    }

                    let _ = response.send(result);

                    if failed {
                        break;
                    }
                }
            }
        }
    }

    async fn process_accept(
        &mut self,
        id: u64,
        topic: String,
        key: Option<String>,
    ) -> Result<AcceptDecision, StorageError> {
        let existing = {
            let index = self
                .index
                .lock()
                .map_err(|_| StorageError::EventIndexPoisoned)?;

            key.as_deref().and_then(|key| index.find_key(key))
        };

        match existing {
            Some((existing_id, existing_topic)) if existing_topic == topic => {
                Ok(AcceptDecision::Existing { id: existing_id })
            }
            Some(_) => Ok(AcceptDecision::Conflict),
            None => {
                let record = JournalRecord::Accepted {
                    id,
                    topic,
                    idempotency_key: key,
                };

                self.journal
                    .append(&record)
                    .await
                    .map_err(StorageError::Journal)?;

                self.update_index(record)?;

                Ok(AcceptDecision::Created { id })
            }
        }
    }

    fn update_index(&self, record: JournalRecord) -> Result<(), StorageError> {
        let mut index = self
            .index
            .lock()
            .map_err(|_| StorageError::EventIndexPoisoned)?;

        match record {
            JournalRecord::Accepted {
                id,
                topic,
                idempotency_key,
            } => index.record_accepted(id, topic, idempotency_key),
            JournalRecord::Delivered { id } => index.record_delivered(id),
            JournalRecord::Failed { id } => index.record_failed(id),
            JournalRecord::RetryScheduled { .. } => {}
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::{
        io::ErrorKind,
        sync::{Arc, Mutex},
        time::Duration,
    };

    use tokio::time::timeout;

    use crate::event_index::EventIndex;

    use super::*;

    #[tokio::test(flavor = "current_thread")]
    async fn storage_writes_and_acknowledges() {
        let directory = tempfile::tempdir().expect("failed to create temp directory");
        let path = directory.path().join("events.jsonl");

        let event_index = Arc::new(Mutex::new(EventIndex::default()));

        timeout(Duration::from_secs(10), async {
            let (storage, writer_handle) = StorageWriter::start_writer(&path, event_index)
                .await
                .expect("failed to start storage writer");

            storage
                .append(JournalRecord::Accepted {
                    id: 42,
                    topic: "invoice.created".to_owned(),
                    idempotency_key: None,
                })
                .await
                .expect("first record was not acknowledged");

            // An acknowledgement must already make the record visible on disk.
            let first_content = tokio::fs::read_to_string(&path)
                .await
                .expect("failed to read acknowledged record");
            let first_record: JournalRecord = serde_json::from_str(&first_content)
                .expect("acknowledged record is not valid JSON");
            assert_eq!(
                first_record,
                JournalRecord::Accepted {
                    id: 42,
                    topic: "invoice.created".to_owned(),
                    idempotency_key: None
                }
            );

            storage
                .append(JournalRecord::Accepted {
                    id: 43,
                    topic: "invoice.paid".to_owned(),
                    idempotency_key: None,
                })
                .await
                .expect("second record was not acknowledged");

            drop(storage);
            writer_handle.await.expect("storage writer panicked");

            let content = tokio::fs::read_to_string(&path)
                .await
                .expect("failed to read journal");
            assert!(content.ends_with('\n'));
            let records: Vec<JournalRecord> = content
                .lines()
                .map(|line| serde_json::from_str(line).expect("invalid JSONL record"))
                .collect();

            assert_eq!(
                records,
                vec![
                    JournalRecord::Accepted {
                        id: 42,
                        topic: "invoice.created".to_owned(),
                        idempotency_key: None
                    },
                    JournalRecord::Accepted {
                        id: 43,
                        topic: "invoice.paid".to_owned(),
                        idempotency_key: None
                    },
                ]
            );
        })
        .await
        .expect("storage acknowledgement test timed out");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn concurrent_storage_handles_write_all_records() {
        let directory = tempfile::tempdir().expect("failed to create temp directory");
        let path = directory.path().join("events.jsonl");

        let event_index = Arc::new(Mutex::new(EventIndex::default()));

        timeout(Duration::from_secs(10), async {
            let (storage, writer_handle) = StorageWriter::start_writer(&path, event_index)
                .await
                .expect("failed to start storage writer");
            let first = storage.clone();
            let second = storage.clone();

            let first_task = tokio::spawn(async move {
                for id in 1..=10 {
                    first
                        .append(JournalRecord::Accepted {
                            id,
                            topic: "invoice.created".to_owned(),
                            idempotency_key: None,
                        })
                        .await
                        .expect("first caller's record was not acknowledged");
                }
            });
            let second_task = tokio::spawn(async move {
                for id in 11..=20 {
                    second
                        .append(JournalRecord::Accepted {
                            id,
                            topic: "invoice.paid".to_owned(),
                            idempotency_key: None,
                        })
                        .await
                        .expect("second caller's record was not acknowledged");
                }
            });

            let (first_result, second_result) = tokio::join!(first_task, second_task);
            first_result.expect("first caller task panicked");
            second_result.expect("second caller task panicked");
            drop(storage);
            writer_handle.await.expect("storage writer panicked");

            let content = tokio::fs::read_to_string(&path)
                .await
                .expect("failed to read journal");
            assert!(content.ends_with('\n'));
            let records: Vec<JournalRecord> = content
                .lines()
                .map(|line| serde_json::from_str(line).expect("invalid JSONL record"))
                .collect();
            assert_eq!(records.len(), 20);

            let ids: Vec<u64> = records
                .iter()
                .map(|record| {
                    let JournalRecord::Accepted {
                        id,
                        topic,
                        idempotency_key: None,
                    } = record
                    else {
                        panic!("unexpected terminal record in accepted-event journal");
                    };
                    let expected_topic = if *id <= 10 {
                        "invoice.created"
                    } else {
                        "invoice.paid"
                    };
                    assert_eq!(topic, expected_topic);
                    *id
                })
                .collect();
            let mut sorted_ids = ids.clone();
            sorted_ids.sort_unstable();
            assert_eq!(sorted_ids, (1..=20).collect::<Vec<u64>>());

            // Each caller preserves its own order; interleaving is unrestricted.
            let first_ids: Vec<u64> = ids.iter().copied().filter(|id| *id <= 10).collect();
            let second_ids: Vec<u64> = ids.iter().copied().filter(|id| *id > 10).collect();
            assert_eq!(first_ids, (1..=10).collect::<Vec<u64>>());
            assert_eq!(second_ids, (11..=20).collect::<Vec<u64>>());
        })
        .await
        .expect("concurrent storage test timed out");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn storage_reports_open_failure() {
        let directory = tempfile::tempdir().expect("failed to create temp directory");
        let path = directory.path().join("missing").join("events.jsonl");

        let event_index = Arc::new(Mutex::new(EventIndex::default()));

        let result = timeout(
            Duration::from_secs(10),
            StorageWriter::start_writer(&path, event_index),
        )
        .await
        .expect("opening the journal did not finish");

        match result {
            Err(error) => assert_eq!(error.kind(), ErrorKind::NotFound),
            Ok((storage, writer_handle)) => {
                drop(storage);
                timeout(Duration::from_secs(10), writer_handle)
                    .await
                    .expect("unexpected storage writer did not stop")
                    .expect("unexpected storage writer panicked");
                panic!("storage writer unexpectedly started with a missing parent directory");
            }
        }
    }
}
