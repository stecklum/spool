use std::{
    collections::{HashMap, HashSet},
    fmt::Display,
};

use serde::{Deserialize, Serialize};
use tokio::io::AsyncWriteExt;

use crate::{event::Event, event_index::EventIndex, retry::RetrySchedule};

#[derive(Debug)]
pub(crate) struct RecoveryState {
    pub(crate) events: Vec<Event>,
    pub(crate) next_id: u64,
    pub(crate) retry_schedules: HashMap<u64, RetrySchedule>,
    pub(crate) event_index: EventIndex,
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
    ConflictingIdempotencyKey {
        line: usize,
        key: String,
    },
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
            RecoveryError::ConflictingIdempotencyKey { line, key } => {
                write!(f, "conflicting idempotency key {} at line:{}", key, line)
            }
        }
    }
}

impl std::error::Error for RecoveryError {}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum RepairOutcome {
    Unchanged,
    Repaired { removed_bytes: usize },
}

#[derive(Debug)]
pub(crate) enum RepairError {
    Io(std::io::Error),
    InvalidPrefixEncoding(std::str::Utf8Error),
    InvalidPrefix(RecoveryError),
    NoCompleteRecord,
    CompleteTailWithoutNewline,
    NonRecoverableTail(serde_json::Error),
    OffsetOverflow,
}

impl Display for RepairError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(error) => write!(f, "Journal repair I/O error: {error}"),
            Self::InvalidPrefixEncoding(error) => {
                write!(f, "Invalid journal prefix encoding: {error}")
            }
            Self::InvalidPrefix(error) => write!(f, "Invalid journal prefix: {error}"),
            Self::NoCompleteRecord => write!(f, "Journal has no complete record to preserve"),
            Self::CompleteTailWithoutNewline => {
                write!(
                    f,
                    "Journal tail is a complete record without a line terminator"
                )
            }
            Self::NonRecoverableTail(error) => {
                write!(f, "Journal tail cannot be repaired: {error}")
            }
            Self::OffsetOverflow => {
                write!(f, "Journal byte offset exceeds the supported file length")
            }
        }
    }
}

impl std::error::Error for RepairError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            Self::InvalidPrefixEncoding(error) => Some(error),
            Self::InvalidPrefix(error) => Some(error),
            Self::NonRecoverableTail(error) => Some(error),
            _ => None,
        }
    }
}

#[derive(Debug)]
pub(crate) enum JournalError {
    Serialization(serde_json::Error),
    Io(std::io::Error),
}

impl std::error::Error for JournalError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Serialization(error) => Some(error),
            Self::Io(error) => Some(error),
        }
    }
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
    Accepted {
        id: u64,
        topic: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        idempotency_key: Option<String>,
    },
    Delivered {
        id: u64,
    },
    Failed {
        id: u64,
    },
    RetryScheduled {
        id: u64,
        next_attempt: u32,
        due_at_unix_ms: u64,
    },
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
            return recover_content("");
        }
        Err(error) => return Err(RecoveryError::Io(error)),
    };

    recover_content(&content)
}

fn recover_content(content: &str) -> Result<RecoveryState, RecoveryError> {
    if !content.is_empty() && !content.ends_with("\n") {
        return Err(RecoveryError::MissingLineTerminator);
    }

    let mut accepted = Vec::<Event>::new();
    let mut completed = HashSet::<u64>::new();
    let mut retry_schedules = HashMap::new();
    let mut event_index = EventIndex::default();

    for (index, line) in content.lines().enumerate() {
        let record: JournalRecord =
            serde_json::from_str(line).map_err(|source| RecoveryError::InvalidRecord {
                line: index + 1,
                source,
            })?;

        match record {
            JournalRecord::Accepted {
                id,
                topic,
                idempotency_key,
            } => {
                if let Some(key) = &idempotency_key
                    && let Some((existing_id, _)) = event_index.find_key(key)
                    && existing_id != id
                {
                    return Err(RecoveryError::ConflictingIdempotencyKey {
                        line: index + 1,
                        key: key.clone(),
                    });
                }

                let event = Event::new(id, &topic);
                accepted.push(event);
                event_index.record_accepted(id, topic, idempotency_key);
            }
            JournalRecord::Delivered { id } => {
                completed.insert(id);
                event_index.record_delivered(id);
            }
            JournalRecord::Failed { id } => {
                completed.insert(id);
                event_index.record_failed(id);
            }
            JournalRecord::RetryScheduled {
                id,
                next_attempt,
                due_at_unix_ms,
            } => {
                retry_schedules.insert(
                    id,
                    RetrySchedule {
                        next_attempt,
                        due_at_unix_ms,
                    },
                );
            }
        };
    }

    let next_id = match accepted.iter().map(|e| e.id()).max() {
        Some(max_id) => max_id.checked_add(1),
        None => {
            return Ok(RecoveryState {
                events: Vec::new(),
                next_id: 1,
                retry_schedules: HashMap::new(),
                event_index,
            });
        }
    };

    let pending: Vec<Event> = accepted
        .into_iter()
        .filter(|event| !completed.contains(&event.id()))
        .collect();

    // Only pending accepted events can have an active retry schedule.
    let pending_ids: HashSet<_> = pending.iter().map(Event::id).collect();
    retry_schedules.retain(|id, _| pending_ids.contains(id));

    match next_id {
        Some(next_id) => Ok(RecoveryState {
            events: pending,
            next_id,
            retry_schedules,
            event_index,
        }),
        None => Err(RecoveryError::IdExhausted),
    }
}

/// Requires exclusive access to the journal; call before starting the storage writer.
pub(crate) async fn repair_trailing_record(
    path: impl AsRef<std::path::Path>,
    backup_path: impl AsRef<std::path::Path>,
) -> Result<RepairOutcome, RepairError> {
    let bytes = match tokio::fs::read(&path).await {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(RepairOutcome::Unchanged);
        }
        Err(error) => return Err(RepairError::Io(error)),
    };

    if bytes.is_empty() || bytes.ends_with(b"\n") {
        let content = std::str::from_utf8(&bytes).map_err(RepairError::InvalidPrefixEncoding)?;
        recover_content(content).map_err(RepairError::InvalidPrefix)?;

        return Ok(RepairOutcome::Unchanged);
    }

    let valid_end = bytes
        .iter()
        .rposition(|byte| *byte == b'\n')
        .ok_or(RepairError::NoCompleteRecord)?
        + 1;

    let prefix =
        std::str::from_utf8(&bytes[..valid_end]).map_err(RepairError::InvalidPrefixEncoding)?;

    recover_content(prefix).map_err(RepairError::InvalidPrefix)?;

    match serde_json::from_slice::<JournalRecord>(&bytes[valid_end..]) {
        Ok(_) => return Err(RepairError::CompleteTailWithoutNewline),
        Err(error) if error.is_eof() => {}
        Err(error) => return Err(RepairError::NonRecoverableTail(error)),
    }

    let new_length = u64::try_from(valid_end).map_err(|_| RepairError::OffsetOverflow)?;

    // Finish the backup before any operation that can modify the original.
    let mut backup = tokio::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(backup_path)
        .await
        .map_err(RepairError::Io)?;

    backup.write_all(&bytes).await.map_err(RepairError::Io)?;
    backup.flush().await.map_err(RepairError::Io)?;
    backup.sync_all().await.map_err(RepairError::Io)?;

    let file = tokio::fs::OpenOptions::new()
        .write(true)
        .open(path)
        .await
        .map_err(RepairError::Io)?;

    file.set_len(new_length).await.map_err(RepairError::Io)?;
    file.sync_all().await.map_err(RepairError::Io)?;

    Ok(RepairOutcome::Repaired {
        removed_bytes: bytes.len() - valid_end,
    })
}

#[cfg(test)]
mod tests {
    use crate::event_index::DeadLetter;

    use super::*;

    #[tokio::test(flavor = "current_thread")]
    async fn repair_removes_incomplete_trailing_record() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("events.jsonl");
        let backup_path = directory.path().join("events.jsonl.bak");
        let mut journal = FileJournal::open(&path).await.unwrap();

        for id in [1, 2] {
            journal
                .append(&JournalRecord::Accepted {
                    id,
                    topic: "überweisung.created".to_owned(),
                    idempotency_key: None,
                })
                .await
                .unwrap();
        }

        drop(journal);

        let prefix = tokio::fs::read(&path).await.unwrap();
        let broken_tail = b"{\"type\":\"accepted\",\"id\":3,\"topic\":";

        let mut file = tokio::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .await
            .unwrap();

        file.write_all(broken_tail).await.unwrap();
        file.flush().await.unwrap();
        drop(file);

        let original = tokio::fs::read(&path).await.unwrap();

        assert!(recover(&path).await.is_err());

        assert_eq!(
            repair_trailing_record(&path, &backup_path).await.unwrap(),
            RepairOutcome::Repaired {
                removed_bytes: broken_tail.len()
            }
        );
        assert_eq!(tokio::fs::read(&backup_path).await.unwrap(), original);
        assert_eq!(tokio::fs::read(&path).await.unwrap(), prefix);

        let recovered = recover(&path).await.unwrap();

        assert_eq!(recovered.next_id, 3);
        assert_eq!(
            recovered.events.iter().map(Event::id).collect::<Vec<_>>(),
            vec![1, 2]
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn repair_rejects_corrupted_prefix() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("events.jsonl");
        let backup_path = directory.path().join("events.jsonl.bak");

        let original = concat!(
            "{\"type\":\"accepted\",\"id\":1,\"topic\":\"invoice.created\"}\n",
            "NOT_JSON\n",
            "{\"type\":\"accepted\",\"id\":3,\"topic\":"
        );

        tokio::fs::write(&path, original).await.unwrap();

        assert!(matches!(
            repair_trailing_record(&path, &backup_path).await,
            Err(RepairError::InvalidPrefix(RecoveryError::InvalidRecord {
                line: 2,
                ..
            }))
        ));
        assert_eq!(tokio::fs::read(&path).await.unwrap(), original.as_bytes());
        assert!(!backup_path.exists());
        assert!(recover(&path).await.is_err());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn repair_preserves_ambiguous_tail() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("events.jsonl");
        let backup_path = directory.path().join("events.jsonl.bak");
        let prefix = "{\"type\":\"accepted\",\"id\":1,\"topic\":\"invoice.created\"}\n";
        let tail = r#"{"type":"accepted","id":2,"topic":"payment.received"}"#;
        let original = format!("{prefix}{tail}");

        tokio::fs::write(&path, &original).await.unwrap();

        assert!(serde_json::from_str::<JournalRecord>(tail).is_ok());
        assert!(matches!(
            repair_trailing_record(&path, &backup_path).await,
            Err(RepairError::CompleteTailWithoutNewline)
        ));
        assert_eq!(tokio::fs::read(&path).await.unwrap(), original.as_bytes());
        assert!(!backup_path.exists());

        let valid = format!("{original}\n");

        tokio::fs::write(&path, &valid).await.unwrap();

        assert_eq!(
            repair_trailing_record(&path, &backup_path).await.unwrap(),
            RepairOutcome::Unchanged
        );
        assert_eq!(tokio::fs::read(&path).await.unwrap(), valid.as_bytes());
        assert!(!backup_path.exists());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn recover_missing_or_empty_journal() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("events.jsonl");

        let recovered = recover(&path).await.expect("missing journal is empty");

        assert!(recovered.events.is_empty());
        assert_eq!(recovered.next_id, 1);
        assert!(recovered.retry_schedules.is_empty());

        tokio::fs::write(&path, b"").await.unwrap();

        let recovered = recover(&path).await.expect("empty journal is empty");

        assert!(recovered.events.is_empty());
        assert_eq!(recovered.next_id, 1);
        assert!(recovered.retry_schedules.is_empty());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn recovery_restores_latest_retry_schedule() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("events.jsonl");
        let content = concat!(
            "{\"type\":\"accepted\",\"id\":42,\"topic\":\"invoice.created\"}\n",
            "{\"type\":\"accepted\",\"id\":7,\"topic\":\"payment.received\"}\n",
            "{\"type\":\"accepted\",\"id\":8,\"topic\":\"shipment.sent\"}\n",
            "{\"type\":\"accepted\",\"id\":2,\"topic\":\"user.created\"}\n",
            "{\"type\":\"retry_scheduled\",\"id\":42,\"next_attempt\":2,\"due_at_unix_ms\":1800000000200}\n",
            "{\"type\":\"retry_scheduled\",\"id\":7,\"next_attempt\":2,\"due_at_unix_ms\":1800000000200}\n",
            "{\"type\":\"delivered\",\"id\":7}\n",
            "{\"type\":\"failed\",\"id\":8}\n",
            "{\"type\":\"retry_scheduled\",\"id\":42,\"next_attempt\":3,\"due_at_unix_ms\":1800000000800}\n",
            "{\"type\":\"retry_scheduled\",\"id\":8,\"next_attempt\":3,\"due_at_unix_ms\":1800000000800}\n",
            "{\"type\":\"retry_scheduled\",\"id\":99,\"next_attempt\":2,\"due_at_unix_ms\":1800000000200}\n",
        );
        tokio::fs::write(&path, content).await.unwrap();

        let recovered = recover(&path).await.unwrap();

        assert_eq!(
            recovered.events.iter().map(Event::id).collect::<Vec<_>>(),
            vec![42, 2]
        );
        assert_eq!(recovered.next_id, 43);
        assert_eq!(
            recovered.retry_schedules,
            HashMap::from([(
                42,
                RetrySchedule {
                    next_attempt: 3,
                    due_at_unix_ms: 1_800_000_000_800
                },
            )])
        );
        assert_eq!(tokio::fs::read_to_string(&path).await.unwrap(), content);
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
                    idempotency_key: None,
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
    async fn recover_skips_terminal_events() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("events.jsonl");
        let content = concat!(
            "{\"type\":\"accepted\",\"id\":7,\"topic\":\"invoice.created\"}\n",
            "{\"type\":\"accepted\",\"id\":2,\"topic\":\"payment.received\"}\n",
            "{\"type\":\"accepted\",\"id\":12,\"topic\":\"shipment.sent\"}\n",
            "{\"type\":\"delivered\",\"id\":7}\n",
            "{\"type\":\"failed\",\"id\":2}\n",
        );
        tokio::fs::write(&path, content).await.unwrap();

        let recovered = recover(&path).await.unwrap();
        let events: Vec<_> = recovered
            .events
            .iter()
            .map(|event| (event.id(), event.topic()))
            .collect();

        assert_eq!(events, vec![(12, "shipment.sent")]);
        assert_eq!(recovered.next_id, 13);
        assert_eq!(tokio::fs::read_to_string(&path).await.unwrap(), content);

        // Filtering completed events must also preserve the order of multiple pending events.
        let content = format!(
            "{content}{}\n{}\n",
            r#"{"type":"accepted","id":4,"topic":"user.updated"}"#,
            r#"{"type":"accepted","id":9,"topic":"user.created"}"#,
        );
        tokio::fs::write(&path, &content).await.unwrap();
        let recovered = recover(&path).await.unwrap();
        let ids: Vec<_> = recovered.events.iter().map(Event::id).collect();
        assert_eq!(ids, vec![12, 4, 9]);
        assert_eq!(recovered.next_id, 13);
        assert_eq!(tokio::fs::read_to_string(&path).await.unwrap(), content);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn recover_all_completed_preserves_next_id() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("events.jsonl");
        let content = concat!(
            "{\"type\":\"accepted\",\"id\":100,\"topic\":\"invoice.created\"}\n",
            "{\"type\":\"accepted\",\"id\":2,\"topic\":\"payment.received\"}\n",
            "{\"type\":\"delivered\",\"id\":100}\n",
            "{\"type\":\"failed\",\"id\":2}\n",
        );
        tokio::fs::write(&path, content).await.unwrap();

        let recovered = recover(&path).await.unwrap();

        assert!(recovered.events.is_empty());
        assert_eq!(recovered.next_id, 101);
        assert_eq!(tokio::fs::read_to_string(&path).await.unwrap(), content);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn recover_rejects_id_overflow_even_when_event_is_completed() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("events.jsonl");
        let content = format!(
            "{{\"type\":\"accepted\",\"id\":{},\"topic\":\"invoice.created\"}}\n\
             {{\"type\":\"delivered\",\"id\":{}}}\n",
            u64::MAX,
            u64::MAX,
        );
        tokio::fs::write(&path, &content).await.unwrap();

        assert!(matches!(
            recover(&path).await,
            Err(RecoveryError::IdExhausted)
        ));
        assert_eq!(tokio::fs::read_to_string(&path).await.unwrap(), content);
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
            idempotency_key: None,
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
            idempotency_key: None,
        };

        let second_record = JournalRecord::Accepted {
            id: 43,
            topic: "payment.received".to_owned(),
            idempotency_key: None,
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
            idempotency_key: None,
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

    #[tokio::test(flavor = "current_thread")]
    async fn recovery_restores_dead_letters() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("events.jsonl");

        let content = concat!(
            "{\"type\":\"accepted\",\"id\":7,\"topic\":\"invoice.created\"}\n",
            "{\"type\":\"accepted\",\"id\":2,\"topic\":\"payment.received\"}\n",
            "{\"type\":\"accepted\",\"id\":12,\"topic\":\"shipment.sent\"}\n",
            "{\"type\":\"delivered\",\"id\":7}\n",
            "{\"type\":\"failed\",\"id\":2}\n",
        );
        tokio::fs::write(&path, content).await.unwrap();

        let recovered = recover(&path).await.unwrap();
        let dead_letters = recovered.event_index.list_failed();

        assert_eq!(
            dead_letters,
            vec![DeadLetter {
                id: 2,
                topic: "payment.received".to_owned()
            }]
        )
    }
}
