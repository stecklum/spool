use std::fmt::Display;

use tokio::sync::{mpsc, oneshot};

use crate::journal::{FileJournal, JournalError, JournalRecord};

pub(crate) struct AppendCommand {
    record: JournalRecord,
    response: oneshot::Sender<Result<(), JournalError>>,
}

impl AppendCommand {
    fn new(record: JournalRecord, response: oneshot::Sender<Result<(), JournalError>>) -> Self {
        AppendCommand { record, response }
    }
}

#[derive(Debug)]
pub(crate) enum StorageError {
    Journal(JournalError),
    WriterStopped,
}

impl std::error::Error for StorageError {}

impl Display for StorageError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StorageError::Journal(err) => write!(f, "journal error: {}", err),
            StorageError::WriterStopped => write!(f, "storage writer stopped unexpectedly"),
        }
    }
}

#[derive(Clone)]
pub(crate) struct StorageHandle {
    sender: mpsc::Sender<AppendCommand>,
}

impl StorageHandle {
    pub(crate) async fn append(&self, record: JournalRecord) -> Result<(), StorageError> {
        let (response_tx, response_rx) = oneshot::channel::<Result<(), JournalError>>();

        let command = AppendCommand::new(record, response_tx);

        self.sender
            .send(command)
            .await
            .map_err(|_| StorageError::WriterStopped)?;

        response_rx
            .await
            .map_err(|_| StorageError::WriterStopped)?
            .map_err(StorageError::Journal)
    }
}

pub(crate) struct StorageWriter {
    journal: FileJournal,
    receiver: mpsc::Receiver<AppendCommand>,
}

impl StorageWriter {
    pub(crate) async fn start_writer(
        path: impl AsRef<std::path::Path>,
    ) -> std::io::Result<(StorageHandle, tokio::task::JoinHandle<()>)> {
        let journal = FileJournal::open(path).await?;
        let (sender, receiver) = mpsc::channel::<AppendCommand>(16);
        let writer = Self { journal, receiver };
        let writer_handle = tokio::spawn(async move { writer.run().await });
        let storage_handle = StorageHandle { sender };
        Ok((storage_handle, writer_handle))
    }

    async fn run(mut self) {
        while let Some(command) = self.receiver.recv().await {
            let result = self.journal.append(&command.record).await;
            let failed = result.is_err();

            let _ = command.response.send(result);

            if failed {
                break;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{io::ErrorKind, time::Duration};

    use tokio::time::timeout;

    use super::*;

    #[tokio::test(flavor = "current_thread")]
    async fn storage_writes_and_acknowledges() {
        let directory = tempfile::tempdir().expect("failed to create temp directory");
        let path = directory.path().join("events.jsonl");

        timeout(Duration::from_secs(10), async {
            let (storage, writer_handle) = StorageWriter::start_writer(&path)
                .await
                .expect("failed to start storage writer");

            storage
                .append(JournalRecord::Accepted {
                    id: 42,
                    topic: "invoice.created".to_owned(),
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
                }
            );

            storage
                .append(JournalRecord::Accepted {
                    id: 43,
                    topic: "invoice.paid".to_owned(),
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
                    },
                    JournalRecord::Accepted {
                        id: 43,
                        topic: "invoice.paid".to_owned(),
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

        timeout(Duration::from_secs(10), async {
            let (storage, writer_handle) = StorageWriter::start_writer(&path)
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
                    let JournalRecord::Accepted { id, topic } = record else {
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

        let result = timeout(Duration::from_secs(10), StorageWriter::start_writer(&path))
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
