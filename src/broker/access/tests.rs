use std::fs;

use super::*;
use crate::broker::store::actor::start_message_store;

const APPS: &str = r#"
version = 1

[[applications]]
namespace = "demo"
application = "worker"
publish = ["queue:jobs"]
consume = ["queue:jobs"]
"#;

const BINDINGS: &str = r#"
[[data_oauth_bindings]]
issuer = "https://id.example.net/"
subject = "worker/identity"
client_id = "worker"
namespace = "demo"
application = "worker"

[[management_oauth_bindings]]
issuer = "https://id.example.net/"
subject = "automation/identity"
client_id = "automation"
namespace = "demo"
permissions = ["queue:list", "subscription:create"]

[[console_grants]]
issuer = "https://id.example.net/"
subject = "operator"
role = "operator"
scope = "namespace"
namespace = "demo"

[[blocked_jwks_keys]]
issuer = "https://id.example.net/"
key_id = "retired-key"
"#;

const LOCAL: &str = r#"
version = 1
[data.api_keys]
enabled = true
max_ttl = "2160h"
[control]
socket = "/run/spool-control/admin.sock"
allowed_uids = [20001]
"#;

#[test]
fn policy_bindings_use_exact_identities_and_resource_scope() {
    let source = format!("{APPS}{BINDINGS}");
    let snapshot = Snapshot::parse(1, &source).unwrap();
    let issuer = "https://id.example.net/";
    let demo = "demo".parse().unwrap();
    let other = "other".parse().unwrap();

    let (namespace, application) = snapshot
        .data_identity(issuer, "worker/identity", "worker")
        .unwrap();
    assert_eq!(namespace, &demo);
    assert_eq!(application.as_str(), "worker");
    assert!(
        snapshot
            .data_identity(issuer, "worker/identity", "automation")
            .is_none()
    );
    assert!(snapshot.management_allowed(
        issuer,
        "automation/identity",
        "automation",
        &demo,
        ManagementPermission::QueueList
    ));
    assert!(!snapshot.management_allowed(
        issuer,
        "automation/identity",
        "automation",
        &demo,
        ManagementPermission::QueueCreate
    ));
    assert!(!snapshot.management_allowed(
        issuer,
        "automation/identity",
        "automation",
        &other,
        ManagementPermission::QueueList
    ));

    let grants = snapshot.console_grants(issuer, "operator").unwrap();
    assert_eq!(grants[0].role, ConsoleRole::Operator);
    assert_eq!(grants[0].namespace.as_ref(), Some(&demo));
    assert!(
        snapshot
            .console_grants(issuer.trim_end_matches('/'), "operator")
            .is_none()
    );
    assert!(snapshot.key_is_blocked(issuer, "retired-key"));
    assert!(!snapshot.key_is_blocked(issuer, "new-key"));
    assert!(!snapshot.key_is_blocked("https://other.example.net/", "retired-key"));

    let queue = Resource {
        kind: ResourceKind::Queue,
        namespace: demo.clone(),
        name: "jobs".parse().unwrap(),
        topic: None,
    };
    assert!(snapshot.references_resource(&queue));
    assert!(!snapshot.references_resource(&Resource {
        namespace: other,
        ..queue
    }));

    for invalid in [
        source.replace("scope = \"namespace\"", "scope = \"broker\""),
        source.replace(
            "application = \"worker\"\n\n[[management",
            "application = \"missing\"\n\n[[management",
        ),
        source.replace(
            "\"queue:list\", \"subscription:create\"",
            "\"queue:list\", \"queue:list\"",
        ),
        source.replace("retired-key", "contains space"),
        format!("{source}{BINDINGS}"),
    ] {
        assert!(Snapshot::parse(1, &invalid).is_err());
    }
}

#[tokio::test]
async fn policy_publication_matches_the_committed_audited_revision() {
    let directory = tempfile::tempdir().unwrap();
    let config_file = directory.path().join("auth.toml");
    let database = directory.path().join("spool.db");
    fs::write(&config_file, LOCAL).unwrap();
    let config = Arc::new(AccessConfig::load(&config_file).unwrap());
    let (store, worker) = start_message_store(database.clone()).await.unwrap();
    let access = Access::start(store.clone(), config.clone()).await.unwrap();
    let mut revision = access.subscribe();
    assert_eq!(revision.borrow_and_update().revision, 0);
    assert!(matches!(
        access.apply(0, APPS.to_owned(), "local:20001".into()).await,
        Err(AccessError::Invalid(
            "policy references an unknown namespace"
        ))
    ));
    let namespace: EntityName = "demo".parse().unwrap();
    store.create_namespace(namespace.clone()).await.unwrap();
    assert!(matches!(
        access.apply(0, APPS.to_owned(), "local:20001".into()).await,
        Err(AccessError::Invalid(
            "policy references an unknown messaging target"
        ))
    ));
    let resource = Resource {
        kind: ResourceKind::Queue,
        namespace,
        name: "jobs".parse().unwrap(),
        topic: None,
    };
    store
        .administer(move |store| {
            store
                .resource(
                    resource,
                    vec![],
                    false,
                    false,
                    &Audit {
                        actor: "local:20001".into(),
                        action: "queue.create",
                        target: "demo/jobs".into(),
                    },
                )
                .map(|()| ((), false))
        })
        .await
        .unwrap();

    let (first, second) = tokio::join!(
        access.apply(0, APPS.to_owned(), "local:20001".into()),
        access.apply(0, APPS.to_owned(), "local:20002".into())
    );
    assert!(matches!(
        (&first, &second),
        (Ok(1), Err(AccessError::Conflict)) | (Err(AccessError::Conflict), Ok(1))
    ));
    assert_eq!(revision.borrow_and_update().revision, 1);
    let restored = Access::start(store.clone(), config).await.unwrap();
    assert_eq!(restored.snapshot().revision, 1);
    assert_eq!(restored.snapshot().authorization.identities().count(), 1);
    let db = rusqlite::Connection::open(database).unwrap();
    let audited: i64 = db
        .query_row(
            "SELECT COUNT(*) FROM admin_audit WHERE action = 'auth.policy.apply'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(audited, 1);

    drop(restored);
    drop(access);
    drop(store);
    worker.join().await.unwrap();
}
