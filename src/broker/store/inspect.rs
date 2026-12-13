use std::{
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};

use rusqlite::{Connection, OpenFlags};
use tokio::sync::Semaphore;

use crate::broker::{
    now_ms,
    scope::{NamespaceAccess, Scope},
};

#[derive(Debug)]
pub(in crate::broker) enum ReadError {
    Busy,
    Unavailable,
}

impl std::fmt::Display for ReadError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Busy => "Read capacity exhausted",
            Self::Unavailable => "Data unavailable",
        })
    }
}

impl std::error::Error for ReadError {}

pub(in crate::broker) mod administration;
pub(in crate::broker) mod catalog;
pub(in crate::broker) mod keys;
mod messages;
pub(in crate::broker) use messages::{DeliveryWithHistory, MessageDetail, MessageList};
mod targets;
pub(in crate::broker) use targets::TargetSample;

#[derive(Clone)]
pub(in crate::broker) struct Reader {
    path: PathBuf,
    slots: Arc<Semaphore>,
}

impl Reader {
    pub(in crate::broker) fn new(path: PathBuf) -> Self {
        Self {
            path,
            slots: Arc::new(Semaphore::new(2)),
        }
    }

    pub(in crate::broker) async fn retention(
        &self,
        after: String,
        allowed: NamespaceAccess,
    ) -> Result<super::retention::RetentionPage, ReadError> {
        self.read(move |db| super::retention::policies(db, &after, allowed.into_sql_filter()))
            .await
    }

    async fn read<T: Send + 'static>(
        &self,
        work: impl FnOnce(&mut Connection) -> rusqlite::Result<T> + Send + 'static,
    ) -> Result<T, ReadError> {
        let permit = self
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| ReadError::Busy)?;
        let path = self.path.clone();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let mut connection =
                Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
            connection.busy_timeout(Duration::from_millis(100))?;
            let deadline = Instant::now() + Duration::from_secs(1);
            connection.progress_handler(1_000, Some(move || Instant::now() >= deadline))?;
            work(&mut connection)
        })
        .await
        .map_err(|_| ReadError::Unavailable)?
        .map_err(|error| {
            if matches!(
                error.sqlite_error_code(),
                Some(
                    rusqlite::ErrorCode::OperationInterrupted
                        | rusqlite::ErrorCode::DatabaseBusy
                        | rusqlite::ErrorCode::DatabaseLocked
                )
            ) {
                ReadError::Busy
            } else {
                tracing::warn!(category = "admin_read", "Administrative read failed");
                ReadError::Unavailable
            }
        })
    }
}
