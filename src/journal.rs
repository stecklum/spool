use std::fmt::Display;

use serde::{Deserialize, Serialize};
use tokio::io::AsyncWriteExt;

use crate::event::Event;

#[derive(Debug)]
pub(crate) struct RecoveryState {
    pub(crate) events: Vec<Event>,
    pub(crate) next_id: u64,
}

#[derive(Debug)]
pub(crate) enum RecoveryError {
    Io(std::io::Error),
    InvalidRecord {
        line: usize,
        source: serde_json::Error,
    },
    MissingLineTerminator,
    IdExhausted,
}

impl Display for RecoveryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RecoveryError::Io(error) => write!(f, "I/O error: {}", error),
            RecoveryError::InvalidRecord { line, source } => {
                write!(f, "Invalid record at line {}: {}", line, source)
            }
            RecoveryError::MissingLineTerminator => write!(f, "Missing line terminator"),
            RecoveryError::IdExhausted => write!(f, "ID exhausted"),
        }
    }
}

impl std::error::Error for RecoveryError {}

#[derive(Debug)]
pub(crate) enum JournalError {
    Serialization(serde_json::Error),
    Io(std::io::Error),
}

impl Display for JournalError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            JournalError::Serialization(err) => write!(f, "serialization error: {}", err),
            JournalError::Io(err) => write!(f, "I/O error: {}", err),
        }
    }
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(crate) enum JournalRecord {
    Accepted { id: u64, topic: String },
}

#[derive(Debug)]
pub(crate) struct FileJournal {
    file: tokio::fs::File,
}

impl FileJournal {
    pub(crate) async fn open(path: impl AsRef<std::path::Path>) -> std::io::Result<Self> {
        let file = tokio::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .await?;

        Ok(FileJournal { file })
    }

    pub(crate) async fn append(&mut self, record: &JournalRecord) -> Result<(), JournalError> {
        let mut bytes = serde_json::to_vec(record).map_err(JournalError::Serialization)?;

        bytes.push(b'\n');

        self.file
            .write_all(&bytes)
            .await
            .map_err(JournalError::Io)?;

        self.file.flush().await.map_err(JournalError::Io)?;
        self.file.sync_data().await.map_err(JournalError::Io)?;

        Ok(())
    }
}

pub(crate) async fn recover(
    path: impl AsRef<std::path::Path>,
) -> Result<RecoveryState, RecoveryError> {
    let content = match tokio::fs::read_to_string(path).await {
        Ok(content) => content,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(RecoveryState {
                events: Vec::new(),
                next_id: 1,
            });
        }
        Err(error) => return Err(RecoveryError::Io(error)),
    };

    if !content.is_empty() && !content.ends_with("\n") {
        return Err(RecoveryError::MissingLineTerminator);
    }

    let mut events = Vec::new();

    for (index, line) in content.lines().enumerate() {
        let record: JournalRecord =
            serde_json::from_str(line).map_err(|source| RecoveryError::InvalidRecord {
                line: index + 1,
                source,
            })?;

        let event = match record {
            JournalRecord::Accepted { id, topic } => Event::new(id, &topic),
        };

        events.push(event);
    }

    match events.iter().map(|e| e.id()).max() {
        Some(max_id) => match max_id.checked_add(1) {
            Some(next_id) => Ok(RecoveryState { events, next_id }),
            None => Err(RecoveryError::IdExhausted),
        },
        None => Ok(RecoveryState { events, next_id: 1 }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "current_thread")]
    async fn recover_missing_or_empty_journal() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("events.jsonl");

        let recovered = recover(&path).await.expect("missing journal is empty");

        assert!(recovered.events.is_empty());
        assert_eq!(recovered.next_id, 1);

        tokio::fs::write(&path, b"").await.unwrap();

        let recovered = recover(&path).await.expect("empty journal is empty");

        assert!(recovered.events.is_empty());
        assert_eq!(recovered.next_id, 1);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn recover_reconstructs_events_and_next_id() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("events.jsonl");
        let expected = [
            (7, "invoice.created"),
            (2, "payment.received"),
            (12, "shipment.sent"),
        ];

        let mut journal = FileJournal::open(&path).await.unwrap();
        for (id, topic) in expected {
            journal
                .append(&JournalRecord::Accepted {
                    id,
                    topic: topic.to_owned(),
                })
                .await
                .unwrap();
        }
        drop(journal);

        let content_before = tokio::fs::read(&path).await.unwrap();
        let recovered = recover(&path).await.expect("valid journal recovers");
        let events: Vec<_> = recovered
            .events
            .iter()
            .map(|event| (event.id(), event.topic()))
            .collect();

        assert_eq!(events, expected);
        assert_eq!(recovered.next_id, 13);
        assert_eq!(tokio::fs::read(&path).await.unwrap(), content_before);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn recover_rejects_corrupted_journal() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("events.jsonl");
        let valid_record = r#"{"type":"accepted","id":7,"topic":"invoice.created"}"#;
        tokio::fs::write(&path, format!("{valid_record}\ninvalid json\n"))
            .await
            .unwrap();

        let error = recover(&path).await.unwrap_err();

        assert!(matches!(
            error,
            RecoveryError::InvalidRecord { line: 2, .. }
        ));

        tokio::fs::write(&path, valid_record).await.unwrap();

        let error = recover(&path).await.unwrap_err();

        assert!(matches!(error, RecoveryError::MissingLineTerminator));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn recover_preserves_other_read_errors() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("events.jsonl");
        tokio::fs::write(&path, [0xff]).await.unwrap();

        let error = recover(&path).await.unwrap_err();

        assert!(matches!(
            error,
            RecoveryError::Io(source) if source.kind() == std::io::ErrorKind::InvalidData
        ));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn journal_creates_and_writes_record() {
        let directory = tempfile::tempdir().expect("failed to create temp directory.");

        let path = directory.path().join("events.jsonl");

        let record = JournalRecord::Accepted {
            id: 42,
            topic: "invoice.created".to_owned(),
        };

        let mut journal = FileJournal::open(&path)
            .await
            .expect("failed to open journal file.");

        journal
            .append(&record)
            .await
            .expect("failed to append record.");

        let file_content = tokio::fs::read_to_string(&path)
            .await
            .expect("failed to read journal file.");

        let record_content: JournalRecord =
            serde_json::from_str(&file_content).expect("failed to deserialize record.");

        assert_eq!(record, record_content);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn journal_appends_without_overwriting() {
        let directory = tempfile::tempdir().expect("failed to create temp directory.");

        let path = directory.path().join("events.jsonl");

        let first_record = JournalRecord::Accepted {
            id: 42,
            topic: "invoice.created".to_owned(),
        };

        let second_record = JournalRecord::Accepted {
            id: 43,
            topic: "payment.received".to_owned(),
        };

        {
            let mut journal = FileJournal::open(&path)
                .await
                .expect("failed to open journal file.");

            journal
                .append(&first_record)
                .await
                .expect("failed to append first record.");

            journal
                .append(&second_record)
                .await
                .expect("failed to append second record.");
        }

        let third_record = JournalRecord::Accepted {
            id: 44,
            topic: "shipment.sent".to_owned(),
        };

        let mut journal = FileJournal::open(&path)
            .await
            .expect("failed to open journal file.");

        journal
            .append(&third_record)
            .await
            .expect("failed to append third record.");

        let file_content = tokio::fs::read_to_string(&path)
            .await
            .expect("failed to read journal file.");

        let records: Vec<JournalRecord> = serde_json::Deserializer::from_str(&file_content)
            .into_iter::<JournalRecord>()
            .map(|result| result.expect("failed to deserialize record."))
            .collect();

        assert_eq!(records, vec![first_record, second_record, third_record]);
        assert_eq!(file_content.lines().count(), 3);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn journal_reports_open_error() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("missing").join("events.jsonl");

        let result = FileJournal::open(&path).await;

        assert!(result.is_err());
        assert_eq!(result.unwrap_err().kind(), std::io::ErrorKind::NotFound);
    }
}
