use std::{
    fs::{self, File, OpenOptions, Permissions},
    io,
    os::unix::fs::{FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use tokio::{
    net::{UnixListener, UnixStream},
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;

use super::{
    access::{Access, AccessError},
    admin::local::LocalAdmin,
    message::EntityName,
    security::ApiKeyId,
    store::{
        StoreError,
        actor::MessageStoreHandle,
        administration::{Audit, Resource, ResourceKind},
    },
};

#[path = "../control_protocol.rs"]
mod protocol;

pub(super) use protocol::default_socket;
use protocol::{Command, KeyInfo, Response};

const MAX_CONNECTIONS: usize = 8;
const KEY_PAGE_SIZE: usize = 100;

pub(super) struct Listener {
    listener: UnixListener,
    _socket: SocketPath,
    _lock: File,
    allowed_uids: Vec<u32>,
}

struct SocketPath {
    path: PathBuf,
    device: u64,
    inode: u64,
}

impl Drop for SocketPath {
    fn drop(&mut self) {
        if let Ok(metadata) = fs::symlink_metadata(&self.path)
            && metadata.file_type().is_socket()
            && metadata.dev() == self.device
            && metadata.ino() == self.inode
        {
            let _ = fs::remove_file(&self.path);
        }
    }
}

impl Listener {
    pub(super) async fn bind(path: &Path, allowed_uids: &[u32]) -> io::Result<Self> {
        let parent = path.parent().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "control socket needs a parent directory",
            )
        })?;
        let directory = fs::symlink_metadata(parent)?;
        let (peer, _other) = UnixStream::pair()?;
        let broker_uid = peer.peer_cred()?.uid();
        if !directory.is_dir() || directory.uid() != broker_uid || directory.mode() & 0o027 != 0 {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "control socket directory must be broker-owned without group write or other access",
            ));
        }
        // Keep the lock until the listener closes and its socket path is removed.
        let lock = lock_socket_path(path, broker_uid)?;
        recover_socket_path(path, broker_uid).await?;
        let listener = UnixListener::bind(path)?;
        let metadata = fs::symlink_metadata(path)?;
        let socket = SocketPath {
            path: path.into(),
            device: metadata.dev(),
            inode: metadata.ino(),
        };
        fs::set_permissions(path, Permissions::from_mode(0o660))?;
        Ok(Self {
            listener,
            _socket: socket,
            _lock: lock,
            allowed_uids: allowed_uids.to_vec(),
        })
    }

    pub(super) async fn serve(
        self,
        store: MessageStoreHandle,
        access: Access,
        max_key_ttl: Option<Duration>,
        local: Option<LocalAdmin>,
        shutdown: CancellationToken,
    ) -> io::Result<()> {
        let mut connections = JoinSet::new();
        loop {
            tokio::select! {
                biased;
                _ = shutdown.cancelled() => break,
                Some(result) = connections.join_next(), if !connections.is_empty() => {
                    result.map_err(io::Error::other)?;
                }
                incoming = self.listener.accept(), if connections.len() < MAX_CONNECTIONS => {
                    let (stream, _) = incoming?;
                    let uid = match stream.peer_cred() {
                        Ok(credential) if self.allowed_uids.contains(&credential.uid()) => {
                            credential.uid()
                        }
                        _ => continue,
                    };
                    let store = store.clone();
                    let access = access.clone();
                    connections.spawn(handle_connection(stream, uid, store, access, max_key_ttl, local.clone()));
                }
            }
        }
        while let Some(result) = connections.join_next().await {
            result.map_err(io::Error::other)?;
        }
        Ok(())
    }
}

fn lock_socket_path(path: &Path, broker_uid: u32) -> io::Result<File> {
    let mut name = path
        .file_name()
        .ok_or(io::ErrorKind::InvalidInput)?
        .to_os_string();
    name.push(".lock");
    let path = path.with_file_name(name);
    let mut options = OpenOptions::new();
    options.read(true).write(true).mode(0o600);
    let lock = match options.clone().create_new(true).open(&path) {
        Ok(lock) => lock,
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
            let metadata = fs::symlink_metadata(&path)?;
            if !metadata.is_file() || metadata.uid() != broker_uid || metadata.mode() & 0o077 != 0 {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "invalid control socket lock file",
                ));
            }
            options.open(path)?
        }
        Err(error) => return Err(error),
    };
    lock.try_lock().map_err(io::Error::from)?;
    Ok(lock)
}

async fn recover_socket_path(path: &Path, broker_uid: u32) -> io::Result<()> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    let occupied = || io::Error::new(io::ErrorKind::AddrInUse, "control socket path is in use");
    if !metadata.file_type().is_socket() || metadata.uid() != broker_uid {
        return Err(occupied());
    }
    match tokio::time::timeout(Duration::from_secs(1), UnixStream::connect(path)).await {
        Ok(Err(error)) if error.kind() == io::ErrorKind::ConnectionRefused => {
            let current = fs::symlink_metadata(path)?;
            if !current.file_type().is_socket()
                || current.uid() != broker_uid
                || (current.dev(), current.ino()) != (metadata.dev(), metadata.ino())
            {
                return Err(occupied());
            }
            fs::remove_file(path)?;
            tracing::info!("Recovered stale broker control socket");
            Ok(())
        }
        Ok(Err(error)) => Err(error),
        _ => Err(occupied()),
    }
}

async fn handle_connection(
    mut stream: UnixStream,
    uid: u32,
    store: MessageStoreHandle,
    access: Access,
    max_key_ttl: Option<Duration>,
    local: Option<LocalAdmin>,
) {
    let mut issued_namespace = None;
    let response = match protocol::read(&mut stream, protocol::MAX_REQUEST_BYTES).await {
        Ok(command) => {
            if let Command::IssueKey { namespace, .. } = &command {
                issued_namespace = Some(namespace.clone());
            }
            execute(command, uid, &store, &access, max_key_ttl, local.as_ref())
                .await
                .unwrap_or_else(|message| Response::Error {
                    message: message.to_owned(),
                })
        }
        Err(_) => Response::Error {
            message: "Invalid control request.".to_owned(),
        },
    };
    if protocol::write(&mut stream, &response, protocol::MAX_RESPONSE_BYTES)
        .await
        .is_err()
        && let (Some(namespace), Response::KeyIssued { id, .. }) = (issued_namespace, response)
        && revoke_key(&store, &namespace, &id, format!("local:uid:{uid}"))
            .await
            .is_err()
    {
        tracing::warn!(
            namespace,
            credential_id = id,
            "undelivered key could not be revoked"
        );
    }
}

async fn execute(
    command: Command,
    uid: u32,
    store: &MessageStoreHandle,
    access: &Access,
    max_key_ttl: Option<Duration>,
    local: Option<&LocalAdmin>,
) -> Result<Response, &'static str> {
    let actor = format!("local:uid:{uid}");
    match command {
        Command::LocalAdminCode { reset } => {
            let code = local
                .ok_or("Local admin is not enabled.")?
                .issue_code(reset)?;
            Ok(Response::LocalAdminCode { code })
        }
        Command::CreateNamespace { namespace } => {
            create_resource(
                store,
                resource(ResourceKind::Namespace, &namespace, &namespace, None)?,
                Vec::new(),
                actor,
            )
            .await
        }
        Command::CreateQueue { namespace, queue } => {
            create_resource(
                store,
                resource(ResourceKind::Queue, &namespace, &queue, None)?,
                Vec::new(),
                actor,
            )
            .await
        }
        Command::CreateTopic { namespace, topic } => {
            create_resource(
                store,
                resource(ResourceKind::Topic, &namespace, &topic, None)?,
                Vec::new(),
                actor,
            )
            .await
        }
        Command::CreateSubscription {
            namespace,
            topic,
            subscription,
            filters,
        } => {
            create_resource(
                store,
                resource(
                    ResourceKind::Subscription,
                    &namespace,
                    &subscription,
                    Some(&topic),
                )?,
                filters,
                actor,
            )
            .await
        }
        Command::MessageHistory {
            namespace,
            id,
            before,
        } => {
            history(
                store,
                namespace,
                super::store::history::Lookup::Message { id, before },
            )
            .await
        }
        Command::DeliveryHistory { namespace, id } => {
            history(
                store,
                namespace,
                super::store::history::Lookup::Delivery(id),
            )
            .await
        }
        Command::RetentionStatus { ref namespace }
        | Command::RetentionEnable { ref namespace, .. }
        | Command::RetentionDisable { ref namespace } => {
            use super::store::retention::RetentionUpdate;
            let namespace = entity(namespace)?;
            let current = store
                .retention_policy(namespace.clone())
                .await
                .map_err(store_error)?;
            let policy = if matches!(command, Command::RetentionStatus { .. }) {
                current
            } else {
                let days = match command {
                    Command::RetentionEnable { days, .. } => Some(days),
                    _ => None,
                };
                store
                    .configure_retention(
                        namespace,
                        RetentionUpdate {
                            enabled: days.is_some(),
                            retention_days: days.unwrap_or(current.retention_days),
                            expected_revision: current.revision,
                        },
                        actor,
                    )
                    .await
                    .map_err(retention_error)?
            };
            Ok(Response::Retention {
                policy: serde_json::to_value(policy)
                    .map_err(|_| "Could not encode retention status.")?,
            })
        }
        Command::RetryPolicy {
            namespace,
            name,
            topic,
            action,
        } => {
            use protocol::RetryAction;
            let namespace = entity(&namespace)?;
            let target = control_target(&name, topic)?;
            let change = match action {
                RetryAction::Show => None,
                RetryAction::Reset { expected_revision } => Some((None, expected_revision)),
                RetryAction::Set(input) => Some((Some(input.policy()?), input.expected_revision)),
            };
            let view = match change {
                None => store.retry_policy(namespace, target).await,
                Some((_, revision)) if revision <= 0 => {
                    return Err("Expected a positive revision.");
                }
                Some((policy, revision)) => {
                    store
                        .configure_retry(namespace, target, policy, revision, actor)
                        .await
                }
            }
            .map_err(|err| match err {
                StoreError::AdminConflict => {
                    "The retry policy changed. Review the current revision and retry."
                }
                other => store_error(other),
            })?;
            Ok(Response::RetryPolicy {
                policy: serde_json::to_value(view)
                    .map_err(|_| "Could not encode the retry policy.")?,
            })
        }
        Command::DeliveryState {
            namespace,
            name,
            topic,
            paused,
        } => {
            let namespace = entity(&namespace)?;
            let target = control_target(&name, topic)?;
            let state = match paused {
                Some(paused) => {
                    store
                        .set_delivery_state(namespace, target, paused, actor)
                        .await
                }
                None => store.delivery_state(namespace, target).await,
            }
            .map_err(store_error)?;
            Ok(Response::DeliveryState {
                paused: state.paused,
                paused_since_ms: state.paused_since_ms,
            })
        }
        Command::ApplyPolicy {
            document,
            expected_revision,
        } => {
            if document.len() > protocol::MAX_DOCUMENT_BYTES {
                return Err("The operator policy exceeds 128 KiB.");
            }
            let revision = access
                .apply(
                    expected_revision.unwrap_or_else(|| access.snapshot().revision),
                    document,
                    actor,
                )
                .await
                .map_err(|error| match error {
                    AccessError::Invalid(message) => message,
                    AccessError::Conflict => {
                        "The active policy changed. Retry with the latest revision."
                    }
                    _ => "The policy could not be applied.",
                })?;
            Ok(Response::PolicyRevision { revision })
        }
        Command::PolicyStatus => Ok(Response::PolicyRevision {
            revision: access.snapshot().revision,
        }),
        Command::IssueKey {
            namespace,
            application,
            ttl_seconds,
        } => {
            let max_ttl = max_key_ttl.ok_or("Data API keys are disabled.")?;
            let ttl = Duration::from_secs(ttl_seconds);
            if ttl.is_zero() || ttl > max_ttl {
                return Err("The key lifetime exceeds the configured limit.");
            }
            let namespace = entity(&namespace)?;
            let application = entity(&application)?;
            let audit = Audit {
                actor,
                action: "key.issue",
                target: format!("{}/{}", namespace.as_str(), application.as_str()),
            };
            let access = access.clone();
            let issued = store
                .administer(move |store| {
                    let allowed = access
                        .snapshot()
                        .authorization
                        .identities()
                        .any(|identity| {
                            identity.namespace() == &namespace
                                && identity.application() == &application
                        });
                    if !allowed {
                        return Err(StoreError::Forbidden);
                    }
                    store
                        .issue_api_key(&namespace, application, ttl, &audit)
                        .map(|issued| (issued, false))
                })
                .await
                .map_err(store_error)?;
            Ok(Response::KeyIssued {
                id: issued.info.id.to_wire_string(),
                credential: issued.credential.to_wire_string(),
            })
        }
        Command::ListKeys { namespace, after } => {
            list_keys(store, &namespace, after.as_deref(), actor).await
        }
        Command::RevokeKey { namespace, id } => {
            revoke_key(store, &namespace, &id, actor).await?;
            Ok(Response::Done)
        }
    }
}

async fn list_keys(
    store: &MessageStoreHandle,
    namespace: &str,
    after: Option<&str>,
    actor: String,
) -> Result<Response, &'static str> {
    let namespace = entity(namespace)?;
    let after = after
        .map(ApiKeyId::try_from_wire)
        .transpose()
        .map_err(|_| "Invalid key ID.")?;
    let audit = Audit {
        actor,
        action: "key.list",
        target: namespace.as_str().to_owned(),
    };
    let (keys, next) = store
        .administer(move |store| {
            let page = store.list_api_keys(&namespace, after, KEY_PAGE_SIZE)?;
            store.audit(&audit)?;
            Ok((page.into_parts(), false))
        })
        .await
        .map_err(store_error)?;
    let items = keys
        .into_iter()
        .map(|key| KeyInfo {
            id: key.id.to_wire_string(),
            application: key.application.as_str().to_owned(),
            created_at_unix_ms: unix_ms(key.created_at),
            expires_at_unix_ms: key.expires_at.map(unix_ms),
            revoked_at_unix_ms: key.revoked_at.map(unix_ms),
        })
        .collect();
    Ok(Response::Keys {
        items,
        next_after: next.map(ApiKeyId::to_wire_string),
    })
}

fn unix_ms(time: SystemTime) -> u64 {
    // SQLite validates these timestamps as nonnegative i64 milliseconds.
    time.duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

async fn revoke_key(
    store: &MessageStoreHandle,
    namespace: &str,
    id: &str,
    actor: String,
) -> Result<(), &'static str> {
    let namespace = entity(namespace)?;
    let id = ApiKeyId::try_from_wire(id).map_err(|_| "Invalid key ID.")?;
    let audit = Audit {
        actor,
        action: "key.revoke",
        target: format!("{}/{}", namespace.as_str(), id.to_wire_string()),
    };
    store
        .revoke_api_key_audited(namespace, id, audit)
        .await
        .map_err(store_error)
}

fn entity(value: &str) -> Result<EntityName, &'static str> {
    value.parse().map_err(|_| "Invalid resource name.")
}

fn resource(
    kind: ResourceKind,
    namespace: &str,
    name: &str,
    topic: Option<&str>,
) -> Result<Resource, &'static str> {
    Ok(Resource {
        kind,
        namespace: entity(namespace)?,
        name: entity(name)?,
        topic: topic.map(entity).transpose()?,
    })
}

async fn create_resource(
    store: &MessageStoreHandle,
    resource: Resource,
    filters: Vec<String>,
    actor: String,
) -> Result<Response, &'static str> {
    let audit = Audit {
        actor,
        action: "resource.create",
        target: format!(
            "{}/{}/{}/{}",
            resource.namespace.as_str(),
            resource.kind.label(),
            resource
                .topic
                .as_ref()
                .map(EntityName::as_str)
                .unwrap_or(""),
            resource.name.as_str()
        ),
    };
    store
        .administer(move |store| {
            store
                .resource(resource, filters, false, false, &audit)
                .map(|()| ((), false))
        })
        .await
        .map_err(store_error)?;
    Ok(Response::Done)
}

async fn history(
    store: &MessageStoreHandle,
    namespace: String,
    lookup: super::store::history::Lookup,
) -> Result<Response, &'static str> {
    if !lookup.valid() {
        return Err("Expected a positive history ID or cursor.");
    }
    let page = store
        .history(entity(&namespace)?, lookup)
        .await
        .map_err(store_error)?
        .ok_or("The message or delivery does not exist in this namespace.")?;
    Ok(Response::History { page })
}

fn retention_error(error: StoreError) -> &'static str {
    match error {
        StoreError::AdminConflict => "Retention changed. Check the current policy and retry.",
        StoreError::InvalidPrune => "Retention requires at least seven whole days.",
        error => store_error(error),
    }
}

fn control_target(
    name: &str,
    topic: Option<String>,
) -> Result<super::delivery::DeliveryTarget, &'static str> {
    use super::delivery::DeliveryTarget;
    let name = entity(name)?;
    Ok(match topic {
        Some(topic) => DeliveryTarget::Subscription {
            topic: entity(&topic)?,
            subscription: name,
        },
        None => DeliveryTarget::Queue(name),
    })
}

fn store_error(error: StoreError) -> &'static str {
    match error {
        StoreError::AdminConflict => "The resource is in use or its state changed.",
        StoreError::ResourceAlreadyExists | StoreError::NamespaceAlreadyExists => {
            "The resource already exists."
        }
        StoreError::NamespaceNotFound => "The namespace does not exist.",
        StoreError::TargetNotFound => "The queue or subscription does not exist in this namespace.",
        StoreError::TopicNotFound => "The topic does not exist in this namespace.",
        StoreError::Resource(_) => "Invalid subscription filter.",
        StoreError::ApiKeyNotFound => "The key does not exist in this namespace.",
        StoreError::Forbidden => "No active application policy for this namespace and application.",
        _ => "The broker could not complete the operation.",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::sync::Arc;

    use crate::broker::{access::AccessConfig, store::actor::start_message_store};

    #[test]
    fn only_retention_conflicts_suggest_reviewing_retention() {
        assert!(!store_error(StoreError::AdminConflict).contains("Retention"));
        assert!(retention_error(StoreError::AdminConflict).contains("Retention"));
    }

    fn private_tempdir() -> tempfile::TempDir {
        tempfile::Builder::new()
            .permissions(Permissions::from_mode(0o700))
            .tempdir()
            .unwrap()
    }

    #[tokio::test]
    async fn control_socket_requires_the_kernel_peer_uid_and_audits_changes() {
        let temp = private_tempdir();
        let db_path = temp.path().join("spool.db");
        let socket = temp.path().join("control.sock");
        let config_path = temp.path().join("auth.toml");
        let uid = fs::metadata(temp.path()).unwrap().uid();
        fs::write(
            &config_path,
            format!(
                r#"
version = 1
[data.api_keys]
enabled = true
max_ttl = "1h"
[control]
socket = "{}"
allowed_uids = [{uid}]
"#,
                socket.display(),
            ),
        )
        .unwrap();
        let (store, worker) = start_message_store(db_path.clone()).await.unwrap();
        let access = Access::start(
            store.clone(),
            Arc::new(AccessConfig::load(&config_path).unwrap()),
        )
        .await
        .unwrap();

        let shutdown = CancellationToken::new();
        let wrong_uid = uid.wrapping_add(1);
        let denied = Listener::bind(&socket, &[wrong_uid]).await.unwrap();
        let denied_server = tokio::spawn(denied.serve(
            store.clone(),
            access.clone(),
            Some(Duration::from_secs(3600)),
            None,
            shutdown.clone(),
        ));
        let namespace = Command::CreateNamespace {
            namespace: "demo".into(),
        };
        assert!(request(&socket, &namespace).await.is_err());
        shutdown.cancel();
        denied_server.await.unwrap().unwrap();
        assert!(matches!(
            store.get_namespace("demo".parse().unwrap()).await,
            Err(StoreError::NamespaceNotFound),
        ));

        let shutdown = CancellationToken::new();
        let allowed = Listener::bind(&socket, &[uid]).await.unwrap();
        let allowed_server = tokio::spawn(allowed.serve(
            store.clone(),
            access,
            Some(Duration::from_secs(3600)),
            None,
            shutdown.clone(),
        ));
        assert!(matches!(
            request(&socket, &namespace).await.unwrap(),
            Response::Done
        ));
        let queue = Command::CreateQueue {
            namespace: "demo".into(),
            queue: "jobs".into(),
        };
        assert!(matches!(
            request(&socket, &queue).await.unwrap(),
            Response::Done
        ));
        let policy = Command::ApplyPolicy {
            expected_revision: Some(0),
            document: r#"
version = 1
[[applications]]
namespace = "demo"
application = "worker"
consume = ["queue:jobs"]
"#
            .into(),
        };
        assert!(matches!(
            request(&socket, &policy).await.unwrap(),
            Response::PolicyRevision { revision: 1 },
        ));
        assert!(matches!(
            request(&socket, &policy).await.unwrap(),
            Response::Error { .. },
        ));
        let key = Command::IssueKey {
            namespace: "demo".into(),
            application: "worker".into(),
            ttl_seconds: 3600,
        };
        let Response::KeyIssued { id, credential } = request(&socket, &key).await.unwrap() else {
            panic!("expected an issued key");
        };
        let key = crate::broker::security::ApiKey::try_from_wire(&credential).unwrap();
        assert_eq!(key.id().to_wire_string(), id);
        let revoke = Command::RevokeKey {
            namespace: "demo".into(),
            id,
        };
        assert!(matches!(
            request(&socket, &revoke).await.unwrap(),
            Response::Done
        ));
        let list = Command::ListKeys {
            namespace: "demo".into(),
            after: None,
        };
        let Response::Keys { items, next_after } = request(&socket, &list).await.unwrap() else {
            panic!("expected key metadata");
        };
        assert_eq!(items.len(), 1);
        assert!(items[0].expires_at_unix_ms.is_some());
        assert!(items[0].revoked_at_unix_ms.is_some());
        assert!(next_after.is_none());
        shutdown.cancel();
        allowed_server.await.unwrap().unwrap();

        let db = rusqlite::Connection::open(db_path).unwrap();
        let audit_count: i64 = db
            .query_row(
                "SELECT count(*) FROM admin_audit WHERE actor=?1",
                [format!("local:uid:{uid}")],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(audit_count, 6);
        drop(store);
        worker.join().await.unwrap();
    }

    async fn request(socket: &Path, command: &Command) -> io::Result<Response> {
        let mut stream = UnixStream::connect(socket).await?;
        protocol::write(&mut stream, command, protocol::MAX_REQUEST_BYTES).await?;
        protocol::read(&mut stream, protocol::MAX_RESPONSE_BYTES).await
    }

    #[tokio::test]
    async fn control_socket_protects_path_and_preserves_existing_files() {
        let temp = private_tempdir();
        let path = temp.path().join("control.sock");
        fs::write(&path, "existing file").unwrap();
        assert!(Listener::bind(&path, &[1000]).await.is_err());
        assert_eq!(fs::read_to_string(&path).unwrap(), "existing file");

        fs::remove_file(&path).unwrap();
        fs::set_permissions(temp.path(), Permissions::from_mode(0o770)).unwrap();
        assert_eq!(
            Listener::bind(&path, &[1000]).await.err().unwrap().kind(),
            io::ErrorKind::PermissionDenied,
        );
        fs::set_permissions(temp.path(), Permissions::from_mode(0o2750)).unwrap();
        let listener = Listener::bind(&path, &[1000]).await.unwrap();
        let metadata = fs::metadata(&path).unwrap();
        assert_eq!(metadata.mode() & 0o777, 0o660);
        assert_eq!(metadata.gid(), fs::metadata(temp.path()).unwrap().gid());
        assert!(Listener::bind(&path, &[1000]).await.is_err());
        drop(listener);
        assert!(!path.exists());
    }

    #[tokio::test]
    async fn control_socket_recovers_stale_path_without_replacing_a_live_listener() {
        let directory = private_tempdir();
        let path = directory.path().join("control.sock");
        let existing = UnixListener::bind(&path).unwrap();
        assert_eq!(
            Listener::bind(&path, &[1000]).await.err().unwrap().kind(),
            io::ErrorKind::AddrInUse
        );
        assert!(UnixStream::connect(&path).await.is_ok());
        drop(existing);
        assert!(fs::symlink_metadata(&path).unwrap().file_type().is_socket());

        let recovered = Listener::bind(&path, &[1000]).await.unwrap();
        assert!(UnixStream::connect(&path).await.is_ok());
        drop(recovered);
        assert!(!path.exists());
    }
}
