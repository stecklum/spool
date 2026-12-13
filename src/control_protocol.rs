use std::{
    io,
    path::{Path, PathBuf},
    time::Duration,
};

use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::UnixStream,
    time::timeout,
};

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum RetryAction {
    Show,
    Set(crate::retry_update::PolicyUpdate),
    Reset { expected_revision: i64 },
}

pub(super) const MAX_DOCUMENT_BYTES: usize = 128 * 1024;
pub(super) const MAX_REQUEST_BYTES: usize = MAX_DOCUMENT_BYTES * 6 + 4096;
pub(super) const MAX_RESPONSE_BYTES: usize = 64 * 1024;

pub(crate) fn default_socket(database: &Path) -> PathBuf {
    database.with_file_name(".spool-control").join("admin.sock")
}

const IO_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Deserialize, Serialize)]
#[serde(tag = "command", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum Command {
    RetryPolicy {
        namespace: String,
        name: String,
        topic: Option<String>,
        action: RetryAction,
    },
    CreateNamespace {
        namespace: String,
    },
    CreateQueue {
        namespace: String,
        queue: String,
    },
    CreateTopic {
        namespace: String,
        topic: String,
    },
    CreateSubscription {
        namespace: String,
        topic: String,
        subscription: String,
        filters: Vec<String>,
    },
    MessageHistory {
        namespace: String,
        id: i64,
        before: Option<i64>,
    },
    DeliveryHistory {
        namespace: String,
        id: i64,
    },
    RetentionStatus {
        namespace: String,
    },
    RetentionEnable {
        namespace: String,
        days: u32,
    },
    RetentionDisable {
        namespace: String,
    },
    DeliveryState {
        namespace: String,
        name: String,
        topic: Option<String>,
        paused: Option<bool>,
    },
    ApplyPolicy {
        document: String,
        expected_revision: Option<i64>,
    },
    PolicyStatus,
    LocalAdminCode {
        reset: bool,
    },
    IssueKey {
        namespace: String,
        application: String,
        ttl_seconds: u64,
    },
    ListKeys {
        namespace: String,
        after: Option<String>,
    },
    RevokeKey {
        namespace: String,
        id: String,
    },
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "result", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum Response {
    RetryPolicy {
        policy: serde_json::Value,
    },
    Done,
    LocalAdminCode {
        code: String,
    },
    DeliveryState {
        paused: bool,
        #[serde(rename = "pausedSinceMs")]
        paused_since_ms: Option<i64>,
    },
    History {
        page: serde_json::Value,
    },
    Retention {
        policy: serde_json::Value,
    },
    PolicyRevision {
        revision: i64,
    },
    KeyIssued {
        id: String,
        credential: String,
    },
    Keys {
        items: Vec<KeyInfo>,
        next_after: Option<String>,
    },
    Error {
        message: String,
    },
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct KeyInfo {
    pub id: String,
    pub application: String,
    pub created_at_unix_ms: u64,
    pub expires_at_unix_ms: Option<u64>,
    pub revoked_at_unix_ms: Option<u64>,
}

pub(super) async fn read<T: DeserializeOwned>(
    stream: &mut UnixStream,
    max_bytes: usize,
) -> io::Result<T> {
    let mut reader = BufReader::new(stream.take(max_bytes as u64 + 1));
    let mut wire = Vec::new();
    timeout(IO_TIMEOUT, reader.read_until(b'\n', &mut wire)).await??;
    if wire.len() > max_bytes || wire.last() != Some(&b'\n') {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid control frame",
        ));
    }
    serde_json::from_slice(&wire)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid control message"))
}

pub(super) async fn write<T: Serialize>(
    stream: &mut UnixStream,
    message: &T,
    max_bytes: usize,
) -> io::Result<()> {
    let mut wire = serde_json::to_vec(message).map_err(io::Error::other)?;
    if wire.len() >= max_bytes {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "control frame too large",
        ));
    }
    wire.push(b'\n');
    timeout(IO_TIMEOUT, stream.write_all(&wire)).await??;
    Ok(())
}
