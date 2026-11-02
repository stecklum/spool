use std::fmt::Display;

use serde::{Deserialize, Serialize};
use tokio::io::AsyncWriteExt;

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

#[cfg(test)]
mod tests {
    use super::*;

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
