use std::{
    fmt::Display,
    path::{Path, PathBuf},
    time::{Duration, SystemTime, SystemTimeError, UNIX_EPOCH},
};

use rusqlite::{Connection, Error, OptionalExtension, Transaction};

use crate::broker::delivery::{DeliveryId, DeliveryTarget, LeasedDelivery};
use crate::broker::message::{
    EntityName, MessageError, MessageHeaders, MessageId, MessageMetadata, MessageTtl, NewMessage,
    PublishTarget, StoredMessage,
};
use crate::broker::resource::ResourceError;
use crate::broker::retry::RetryError;
use crate::broker::security::ApiKeyGenerationError;

mod access;
pub(crate) mod actor;
pub(in crate::broker) use actor::AccessGuard;
pub(in crate::broker) mod administration;
mod api_keys;
#[cfg(unix)]
pub mod backup;
mod consume;
#[cfg(test)]
pub(super) mod crash_tests;
mod dead_letters;
pub(in crate::broker) mod delivery_pause;
pub(in crate::broker) mod history;
pub(super) mod inspect;
mod migrations;
mod namespaces;
mod projection;
mod publish;
mod receipts;
mod recovery;
mod resources;
pub(super) mod retention;
pub(super) mod retry_policy;
mod scope;
pub(super) mod statistics;
#[cfg(test)]
mod tests;

#[cfg(test)]
pub(in crate::broker) use migrations::LATEST_SCHEMA_VERSION;
#[cfg(test)]
pub(in crate::broker) use tests::database_at_version;

const INSERT_MESSAGE: &str = include_str!("store/scripts/insert_message.sql");
const GET_MESSAGE: &str = include_str!("store/scripts/get_message.sql");

#[derive(Debug)]
pub(crate) enum StoreError {
    Open {
        path: PathBuf,
        source: Error,
    },
    Configure {
        setting: &'static str,
        source: Error,
    },
    JournalMode {
        actual: String,
    },
    Migration(Error),
    ExistingInstallationRequiresConfig,
    UnsupportedSchemaVersion {
        version: i64,
    },
    Insert(Error),
    Read(Error),
    WriteResource(Error),
    ReadResource(Error),
    ResourceAlreadyExists,
    WriteNamespace(Error),
    ReadNamespace(Error),
    NamespaceAlreadyExists,
    NamespaceNotFound,
    GenerateApiKey(ApiKeyGenerationError),
    InsertApiKey(Error),
    ReadApiKey(Error),
    RevokeApiKey(Error),
    ApiKeyNotFound,
    InvalidApiKeyLifetime,
    CredentialInvalid,
    AccessChanged,
    InvalidPageLimit,
    TopicNotFound,
    TargetNotFound,
    NoMatchingSubscriptions,
    DeduplicationConflict,
    InvalidSchedule,
    Publish(Error),
    #[cfg(test)]
    PublishGroup(std::sync::Arc<StoreError>),
    Receive(Error),
    #[cfg(all(unix, feature = "amqp"))]
    DeliveryTooLarge,
    InvalidReceiveLimit,
    InvalidCompleteBatch,
    StatisticsInterrupted,
    InvalidPrune,
    Prune(Error),
    Admin(Error),
    AdminConflict,
    Forbidden,
    ReadLeaseScope(Error),
    InvalidReceiveWait,
    Complete(Error),
    Renew(Error),
    Abandon(Error),
    DeadLetter(Error),
    #[cfg(all(unix, feature = "amqp"))]
    Release(Error),
    Retry(RetryError),
    ReadDeadLetters(Error),
    InvalidDeadLetterLimit,
    LeaseLost,
    Resource(ResourceError),
    SystemTime(SystemTimeError),
    Message(MessageError),
    EncodeHeaders(serde_json::Error),
    TimestampOutOfRange,
    InvalidStoredData {
        field: &'static str,
        source: Option<MessageError>,
    },
    ThreadStart(std::io::Error),
    WorkerStopped,
    WorkerPanicked,
    Join(tokio::task::JoinError),
}

impl StoreError {
    pub(super) fn diagnostic_reason(&self) -> Option<&'static str> {
        use rusqlite::ErrorCode;

        let reason = match self {
            Self::InvalidStoredData { .. } | Self::EncodeHeaders(_) => "invalid_stored_data",
            Self::ThreadStart(_) | Self::WorkerStopped | Self::WorkerPanicked | Self::Join(_) => {
                "worker_unavailable"
            }
            Self::SystemTime(_) | Self::TimestampOutOfRange => "clock",
            Self::GenerateApiKey(_) => "credential_generation",
            error => match std::error::Error::source(error)?.downcast_ref::<rusqlite::Error>()? {
                rusqlite::Error::SqliteFailure(code, _) => match code.code {
                    ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked => "sqlite_busy",
                    ErrorCode::DiskFull => "disk_full",
                    ErrorCode::SystemIoFailure | ErrorCode::CannotOpen | ErrorCode::ReadOnly => {
                        "sqlite_io"
                    }
                    ErrorCode::DatabaseCorrupt | ErrorCode::NotADatabase => "sqlite_corrupt",
                    _ => "sqlite",
                },
                _ => "sqlite",
            },
        };
        Some(reason)
    }

    fn invalid_stored_data(field: &'static str, source: Option<MessageError>) -> Self {
        Self::InvalidStoredData { field, source }
    }
}

impl Display for StoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Open { path, source } => {
                write!(
                    f,
                    "failed to open SQLite store at {}: {source}",
                    path.display()
                )
            }
            Self::Configure { setting, source } => {
                write!(f, "failed to configure SQLite setting {setting}: {source}")
            }
            Self::JournalMode { actual } => {
                write!(f, "SQLite store requires journal mode WAL, got {actual:?}")
            }
            Self::ExistingInstallationRequiresConfig => write!(
                f,
                "existing database requires its authentication configuration (set SPOOL_AUTH_CONFIG)"
            ),
            Self::Migration(error) => write!(f, "failed to migrate SQLite schema: {error}"),
            Self::UnsupportedSchemaVersion { version } => {
                write!(f, "unsupported SQLite schema version {version}")
            }
            Self::Insert(error) => write!(f, "failed to insert message into SQLite: {error}"),
            Self::Read(error) => write!(f, "failed to read message from SQLite: {error}"),
            Self::WriteResource(error) => write!(f, "failed to create broker resource: {error}"),
            Self::ReadResource(error) => write!(f, "failed to read broker resource: {error}"),
            Self::ResourceAlreadyExists => f.write_str("broker resource already exists"),
            Self::WriteNamespace(error) => write!(f, "failed to create broker namespace: {error}"),
            Self::ReadNamespace(error) => write!(f, "failed to read broker namespace: {error}"),
            Self::NamespaceAlreadyExists => f.write_str("broker namespace already exists"),
            Self::NamespaceNotFound => f.write_str("broker namespace not found"),
            Self::GenerateApiKey(error) => error.fmt(f),
            Self::InsertApiKey(error) => write!(f, "failed to store API key: {error}"),
            Self::ReadApiKey(error) => write!(f, "failed to read API key: {error}"),
            Self::RevokeApiKey(error) => write!(f, "failed to revoke API key: {error}"),
            Self::ApiKeyNotFound => f.write_str("API key not found in namespace"),
            Self::InvalidApiKeyLifetime => {
                f.write_str("API key lifetime must be between one second and 90 days")
            }
            Self::CredentialInvalid => f.write_str("receive credential expired or was revoked"),
            Self::AccessChanged => f.write_str("access policy changed while waiting to receive"),
            Self::InvalidPageLimit => f.write_str("page limit must be in 1..=100"),
            Self::TopicNotFound => f.write_str("topic not found in namespace"),
            Self::TargetNotFound => f.write_str("broker target not found in namespace"),
            Self::NoMatchingSubscriptions => {
                f.write_str("no subscription matches the message subject")
            }
            Self::InvalidSchedule => write!(f, "schedule must be in the next 30 days"),
            Self::DeduplicationConflict => {
                f.write_str("deduplication key already refers to different message content")
            }
            #[cfg(test)]
            Self::PublishGroup(error) => write!(f, "publish group failed: {error}"),
            Self::Publish(error) => write!(f, "failed to publish message in SQLite: {error}"),
            #[cfg(all(unix, feature = "amqp"))]
            Self::DeliveryTooLarge => f.write_str("delivery exceeds the peer message size limit"),
            Self::Receive(error) => write!(f, "failed to reserve delivery in SQLite: {error}"),
            Self::Forbidden => f.write_str("consumer access is forbidden"),
            Self::ReadLeaseScope(error) => {
                write!(f, "failed to read delivery lease scope: {error}")
            }
            Self::InvalidReceiveLimit => f.write_str("receive batch limit must be in 1..=100"),
            Self::Prune(error) => write!(f, "retention failed: {error}"),
            Self::Admin(error) => write!(f, "administration failed: {error}"),
            Self::AdminConflict => {
                f.write_str("administrative change conflicts with existing state")
            }
            Self::InvalidPrune => f.write_str("invalid retention cutoff, cursor, or scan limit"),
            Self::StatisticsInterrupted => f.write_str("storage statistics sampling interrupted"),
            Self::InvalidCompleteBatch => f.write_str(
                "complete batch must contain 1..=100 unique delivery IDs in one namespace",
            ),
            Self::InvalidReceiveWait => f.write_str("receive wait must be at most 30 seconds"),
            Self::Complete(error) => write!(f, "failed to complete delivery in SQLite: {error}"),
            Self::Renew(error) => write!(f, "failed to renew delivery lease in SQLite: {error}"),
            #[cfg(all(unix, feature = "amqp"))]
            Self::Release(error) => write!(f, "release delivery failed: {error}"),
            Self::Abandon(error) => {
                write!(f, "failed to abandon delivery lease in SQLite: {error}")
            }
            Self::DeadLetter(error) => {
                write!(f, "failed to dead-letter delivery in SQLite: {error}")
            }
            Self::Retry(error) => write!(f, "failed to schedule delivery retry: {error}"),
            Self::ReadDeadLetters(error) => write!(f, "failed to read dead letters: {error}"),
            Self::InvalidDeadLetterLimit => f.write_str("dead-letter limit must be in 1..=100"),
            Self::LeaseLost => f.write_str("delivery lease is no longer valid"),
            Self::Resource(error) => write!(f, "invalid broker resource: {error}"),
            Self::SystemTime(error) => {
                write!(f, "system clock is before the Unix epoch: {error}")
            }
            Self::Message(error) => write!(f, "invalid message data: {error}"),
            Self::EncodeHeaders(error) => write!(f, "failed to encode message headers: {error}"),
            Self::TimestampOutOfRange => {
                write!(
                    f,
                    "message timestamp is outside the supported Unix millisecond range"
                )
            }
            Self::InvalidStoredData { field, .. } => write!(f, "invalid stored data: {field}"),
            Self::ThreadStart(error) => write!(f, "failed to start message store thread: {error}"),
            Self::WorkerStopped => write!(f, "message store worker stopped"),
            Self::WorkerPanicked => write!(f, "message store thread panicked"),
            Self::Join(error) => write!(f, "failed to await message store thread join: {error}"),
        }
    }
}

impl std::error::Error for StoreError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            #[cfg(all(unix, feature = "amqp"))]
            Self::DeliveryTooLarge => None,
            Self::Open { source, .. } | Self::Configure { source, .. } => Some(source),
            Self::Migration(error) | Self::Insert(error) | Self::Read(error) => Some(error),
            Self::WriteResource(error) | Self::ReadResource(error) => Some(error),
            Self::WriteNamespace(error) | Self::ReadNamespace(error) => Some(error),
            Self::GenerateApiKey(error) => Some(error),
            Self::InsertApiKey(error) | Self::ReadApiKey(error) | Self::RevokeApiKey(error) => {
                Some(error)
            }
            Self::ReadLeaseScope(error) | Self::Prune(error) | Self::Admin(error) => Some(error),
            #[cfg(test)]
            Self::PublishGroup(error) => Some(error.as_ref()),
            Self::Publish(error) | Self::Receive(error) | Self::Complete(error) => Some(error),
            #[cfg(all(unix, feature = "amqp"))]
            Self::Release(error) => Some(error),
            Self::Renew(error)
            | Self::Abandon(error)
            | Self::DeadLetter(error)
            | Self::ReadDeadLetters(error) => Some(error),
            Self::Retry(error) => Some(error),
            Self::Resource(error) => Some(error),
            Self::SystemTime(error) => Some(error),
            Self::Message(error) => Some(error),
            Self::EncodeHeaders(error) => Some(error),
            Self::InvalidStoredData {
                source: Some(error),
                ..
            } => Some(error),
            Self::ThreadStart(error) => Some(error),
            Self::Join(error) => Some(error),
            Self::JournalMode { .. }
            | Self::ExistingInstallationRequiresConfig
            | Self::UnsupportedSchemaVersion { .. }
            | Self::ResourceAlreadyExists
            | Self::NamespaceAlreadyExists
            | Self::NamespaceNotFound
            | Self::ApiKeyNotFound
            | Self::InvalidApiKeyLifetime
            | Self::CredentialInvalid
            | Self::AccessChanged
            | Self::InvalidPageLimit
            | Self::TopicNotFound
            | Self::TargetNotFound
            | Self::NoMatchingSubscriptions
            | Self::DeduplicationConflict
            | Self::InvalidSchedule
            | Self::InvalidDeadLetterLimit
            | Self::Forbidden
            | Self::InvalidReceiveLimit
            | Self::InvalidPrune
            | Self::StatisticsInterrupted
            | Self::InvalidCompleteBatch
            | Self::InvalidReceiveWait
            | Self::LeaseLost
            | Self::InvalidStoredData { source: None, .. }
            | Self::TimestampOutOfRange
            | Self::WorkerStopped
            | Self::WorkerPanicked
            | Self::AdminConflict => None,
        }
    }
}

struct RawStoredMessage {
    id: i64,
    target_kind: String,
    target_name: String,
    subject: String,
    content_type: String,
    payload: Vec<u8>,
    headers_json: String,
    correlation_id: Option<String>,
    deduplication_key: Option<String>,
    ordering_key: Option<String>,
    accepted_at_unix_ms: i64,
    ttl_ms: Option<i64>,
    scheduled_at_unix_ms: Option<i64>,
    expires_at_unix_ms: Option<i64>,
}

impl RawStoredMessage {
    fn from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            id: row.get("id")?,
            target_kind: row.get("target_kind")?,
            target_name: row.get("target_name")?,
            subject: row.get("subject")?,
            content_type: row.get("content_type")?,
            payload: row.get("payload")?,
            headers_json: row.get("headers_json")?,
            correlation_id: row.get("correlation_id")?,
            ordering_key: row.get("ordering_key")?,
            deduplication_key: row.get("deduplication_key")?,
            accepted_at_unix_ms: row.get("accepted_at_unix_ms")?,
            ttl_ms: row.get("ttl_ms")?,
            scheduled_at_unix_ms: row.get("scheduled_at_unix_ms")?,
            expires_at_unix_ms: row.get("expires_at_unix_ms")?,
        })
    }
}

impl TryFrom<RawStoredMessage> for StoredMessage {
    type Error = StoreError;

    fn try_from(raw: RawStoredMessage) -> Result<Self, Self::Error> {
        let id = message_id_from_sql(raw.id)
            .map_err(|error| StoreError::invalid_stored_data("id", Some(error)))?;
        let accepted_at = unix_ms_to_system_time(raw.accepted_at_unix_ms)
            .map_err(|_| StoreError::invalid_stored_data("accepted_at_unix_ms", None))?;

        let target_name = raw
            .target_name
            .parse()
            .map_err(|error| StoreError::invalid_stored_data("target_name", Some(error)))?;
        let target = match raw.target_kind.as_str() {
            "queue" => PublishTarget::Queue(target_name),
            "topic" => PublishTarget::Topic(target_name),
            _ => return Err(StoreError::invalid_stored_data("target_kind", None)),
        };
        let subject = raw
            .subject
            .parse()
            .map_err(|error| StoreError::invalid_stored_data("subject", Some(error)))?;
        let content_type = raw
            .content_type
            .parse()
            .map_err(|_| StoreError::invalid_stored_data("content_type", None))?;

        let entries: Vec<(String, String)> = serde_json::from_str(&raw.headers_json)
            .map_err(|_| StoreError::invalid_stored_data("headers_json", None))?;
        let headers = MessageHeaders::try_from_entries(entries)
            .map_err(|error| StoreError::invalid_stored_data("headers_json", Some(error)))?;
        let metadata = MessageMetadata::try_new(headers, raw.correlation_id, raw.deduplication_key)
            .map_err(|error| StoreError::invalid_stored_data("metadata", Some(error)))?;
        let mut message =
            NewMessage::try_new(target, subject, content_type, raw.payload.into(), metadata)
                .map_err(|error| StoreError::invalid_stored_data("payload", Some(error)))?;

        let available_at = initial_availability(raw.accepted_at_unix_ms, raw.scheduled_at_unix_ms)
            .map_err(|_| StoreError::invalid_stored_data("scheduled_at_unix_ms", None))?;
        if let Some(key) = raw.ordering_key {
            message = message
                .with_ordering_key(key)
                .map_err(|error| StoreError::invalid_stored_data("ordering_key", Some(error)))?;
        }
        if let Some(schedule) = raw.scheduled_at_unix_ms {
            message = message.with_schedule(schedule);
        }

        match (raw.ttl_ms, raw.expires_at_unix_ms) {
            (None, None) => {}
            (Some(ttl_ms), Some(expires_at)) => {
                let ttl = u64::try_from(ttl_ms)
                    .map_err(|_| MessageError::InvalidTtl)
                    .and_then(MessageTtl::try_from)
                    .map_err(|error| StoreError::invalid_stored_data("ttl_ms", Some(error)))?;
                if available_at.checked_add(ttl_ms) != Some(expires_at) {
                    return Err(StoreError::invalid_stored_data("expires_at_unix_ms", None));
                }
                message = message.with_ttl(ttl);
            }
            _ => return Err(StoreError::invalid_stored_data("message TTL", None)),
        }

        Ok(Self::new(id, accepted_at, message))
    }
}

pub(super) fn system_time_to_unix_ms(time: SystemTime) -> Result<i64, StoreError> {
    let duration = time
        .duration_since(UNIX_EPOCH)
        .map_err(StoreError::SystemTime)?;
    i64::try_from(duration.as_millis()).map_err(|_| StoreError::TimestampOutOfRange)
}

pub(super) fn unix_ms_to_system_time(millis: i64) -> Result<SystemTime, StoreError> {
    let millis = u64::try_from(millis).map_err(|_| StoreError::TimestampOutOfRange)?;
    UNIX_EPOCH
        .checked_add(Duration::from_millis(millis))
        .ok_or(StoreError::TimestampOutOfRange)
}

fn message_id_from_sql(id: i64) -> Result<MessageId, MessageError> {
    MessageId::try_from(u64::try_from(id).map_err(|_| MessageError::InvalidMessageId)?)
}

fn message_id_to_sql(id: MessageId) -> Result<i64, StoreError> {
    i64::try_from(id.as_u64()).map_err(|_| StoreError::Message(MessageError::InvalidMessageId))
}

fn delivery_id_from_sql(id: i64) -> Result<DeliveryId, StoreError> {
    u64::try_from(id)
        .ok()
        .and_then(|id| DeliveryId::try_from(id).ok())
        .ok_or_else(|| StoreError::invalid_stored_data("deliveries.id", None))
}

fn delivery_target_params(target: &DeliveryTarget) -> (&'static str, &str, Option<&str>) {
    match target {
        DeliveryTarget::Queue(queue) => ("queue", queue.as_str(), None),
        DeliveryTarget::Subscription {
            topic,
            subscription,
        } => ("topic", topic.as_str(), Some(subscription.as_str())),
    }
}

pub(crate) struct SqliteMessageStore {
    connection: Connection,
    metrics: super::metrics::BrokerMetrics,
    retention_enabled: std::sync::Arc<std::sync::atomic::AtomicU64>,
}

pub(super) struct ReceiveBatchResult<T = LeasedDelivery> {
    pub deliveries: Vec<T>,
    pub next_wakeup_at_unix_ms: Option<i64>,
    // The target needs another storage command before it can be considered empty.
    pub continue_recovery: bool,
}

impl<T> std::fmt::Debug for ReceiveBatchResult<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReceiveBatchResult")
            .field("delivery_count", &self.deliveries.len())
            .field("next_wakeup_at_unix_ms", &self.next_wakeup_at_unix_ms)
            .field("continue_recovery", &self.continue_recovery)
            .finish()
    }
}

impl SqliteMessageStore {
    pub(crate) fn open(path: &Path) -> Result<Self, StoreError> {
        Self::open_profile(path, false)
    }

    pub(super) fn open_profile(path: &Path, local_defaults: bool) -> Result<Self, StoreError> {
        let mut connection = Connection::open(path).map_err(|source| StoreError::Open {
            path: path.to_path_buf(),
            source,
        })?;

        connection
            .busy_timeout(Duration::from_secs(5))
            .map_err(|source| StoreError::Configure {
                setting: "busy_timeout",
                source,
            })?;

        if local_defaults {
            migrations::check_local_profile(&connection)?;
        }

        let mode: String = connection
            .query_row("PRAGMA journal_mode = WAL", [], |row| row.get(0))
            .map_err(|source| StoreError::Configure {
                setting: "journal_mode",
                source,
            })?;

        if mode.ne("wal") {
            return Err(StoreError::JournalMode { actual: mode });
        }

        connection
            .pragma_update(None, "synchronous", "FULL")
            .map_err(|source| StoreError::Configure {
                setting: "synchronous",
                source,
            })?;

        connection
            .pragma_update(None, "foreign_keys", "ON")
            .map_err(|source| StoreError::Configure {
                setting: "foreign_keys",
                source,
            })?;

        migrations::migrate(&mut connection, local_defaults)?;

        let metrics = super::metrics::BrokerMetrics::new(&super::metrics::meter());
        for reason in ["ttl_expired", "max_attempts", "consumer_rejected"] {
            metrics
                .dead_lettered
                .add(0, &[opentelemetry::KeyValue::new("reason", reason)]);
        }
        let retention_enabled =
            std::sync::atomic::AtomicU64::new(retention::automatic::enabled_count(&connection)?)
                .into();
        Ok(Self {
            retention_enabled,
            connection,
            metrics,
        })
    }

    #[cfg(test)]
    pub(crate) fn insert_message(
        &mut self,
        namespace: &EntityName,
        message: NewMessage,
    ) -> Result<StoredMessage, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(StoreError::Insert)?;
        namespaces::require_namespace(&tx, namespace)?;
        let inserted = insert_message_on(&tx, namespace, &message)?;
        tx.commit().map_err(StoreError::Insert)?;

        Ok(StoredMessage::new(
            inserted.id,
            inserted.accepted_at,
            message,
        ))
    }

    #[cfg(test)]
    pub(crate) fn get_message(
        &self,
        namespace: &EntityName,
        id: MessageId,
    ) -> Result<Option<StoredMessage>, StoreError> {
        get_message_on(&self.connection, namespace, id)
    }
}

const MAX_SCHEDULE_AHEAD_MS: i64 = 30 * 24 * 60 * 60 * 1000;

fn initial_availability(accepted: i64, schedule: Option<i64>) -> Result<i64, StoreError> {
    match schedule {
        Some(time) if time <= accepted || time.saturating_sub(accepted) > MAX_SCHEDULE_AHEAD_MS => {
            Err(StoreError::InvalidSchedule)
        }
        Some(time) => Ok(time),
        None => Ok(accepted),
    }
}

struct InsertedMessage {
    ordering_key: Option<String>,
    id: MessageId,
    accepted_at: SystemTime,
    available_at_unix_ms: i64,
    expires_at_unix_ms: Option<i64>,
}

fn insert_message_on(
    connection: &Connection,
    namespace: &EntityName,
    message: &NewMessage,
) -> Result<InsertedMessage, StoreError> {
    insert_message_at(connection, namespace, message, SystemTime::now())
}

fn insert_message_at(
    connection: &Connection,
    namespace: &EntityName,
    message: &NewMessage,
    now: SystemTime,
) -> Result<InsertedMessage, StoreError> {
    let accepted_at_unix_ms = system_time_to_unix_ms(now)?;
    let accepted_at = unix_ms_to_system_time(accepted_at_unix_ms)?;
    let ttl_ms = message
        .ttl()
        .map(|ttl| i64::try_from(ttl.as_millis()))
        .transpose()
        .map_err(|_| StoreError::TimestampOutOfRange)?;
    let schedule = message.scheduled_at_unix_ms();
    let available_at_unix_ms = initial_availability(accepted_at_unix_ms, schedule)?;
    let expiration = |start: i64| {
        ttl_ms
            .map(|ttl| {
                start
                    .checked_add(ttl)
                    .ok_or(StoreError::TimestampOutOfRange)
            })
            .transpose()
    };
    let acceptance_expires_at = expiration(accepted_at_unix_ms)?;
    let expires_at_unix_ms = expiration(available_at_unix_ms)?;
    let payload: &[u8] = message.payload().as_ref();
    let metadata = message.metadata();
    let header_entries: Vec<_> = metadata.headers().values().iter().collect();
    let headers_json = serde_json::to_string(&header_entries).map_err(StoreError::EncodeHeaders)?;
    connection
        .execute(
            INSERT_MESSAGE,
            rusqlite::params![
                namespace.as_str(),
                message.target().kind(),
                message.target().entity_name(),
                message.subject().as_str(),
                message.content_type().to_string(),
                payload,
                headers_json,
                metadata.correlation_id().as_deref(),
                metadata.deduplication_key().as_deref(),
                accepted_at_unix_ms,
                ttl_ms,
                acceptance_expires_at,
                schedule,
                message.ordering_key(),
            ],
        )
        .map_err(StoreError::Insert)?;
    let id = message_id_from_sql(connection.last_insert_rowid()).map_err(StoreError::Message)?;

    Ok(InsertedMessage {
        ordering_key: message.ordering_key().map(str::to_owned),
        id,
        accepted_at,
        available_at_unix_ms,
        expires_at_unix_ms,
    })
}

fn get_message_on(
    connection: &Connection,
    namespace: &EntityName,
    id: MessageId,
) -> Result<Option<StoredMessage>, StoreError> {
    let sql_id = message_id_to_sql(id)?;
    let raw = connection
        .query_row(
            GET_MESSAGE,
            rusqlite::params![namespace.as_str(), sql_id],
            RawStoredMessage::from_row,
        )
        .optional()
        .map_err(StoreError::Read)?;
    raw.map(StoredMessage::try_from).transpose()
}

fn get_delivery_message_on(
    tx: &Transaction<'_>,
    namespace: &EntityName,
    target: &DeliveryTarget,
    message_id: i64,
) -> Result<StoredMessage, StoreError> {
    let message_id = message_id_from_sql(message_id)
        .map_err(|error| StoreError::invalid_stored_data("deliveries.message_id", Some(error)))?;
    let message = get_message_on(tx, namespace, message_id)?
        .ok_or_else(|| StoreError::invalid_stored_data("deliveries.message_id", None))?;
    let (kind, name, _) = delivery_target_params(target);
    let publish_target = message.message().target();
    if publish_target.kind() != kind || publish_target.entity_name() != name {
        return Err(StoreError::invalid_stored_data("deliveries.target", None));
    }
    Ok(message)
}
