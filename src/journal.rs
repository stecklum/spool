#[cfg(test)]
mod tests;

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
