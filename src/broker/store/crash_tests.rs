use crate::broker::store::LATEST_SCHEMA_VERSION;
use std::path::Path;

use bytes::Bytes;
use rusqlite::types::Value;

use crate::broker::{
    crash_support::{CrashPoint, CrashProcess, REPETITIONS, assert_database_integrity},
    message::MessageTtl,
    publish::PublishOutcome,
    resource::EntityKey,
};

use super::{Connection, EntityName, NewMessage, PublishTarget, SqliteMessageStore, tests};

pub(super) fn namespace() -> EntityName {
    "demo".parse().unwrap()
}

pub(super) fn jobs() -> PublishTarget {
    PublishTarget::Queue("jobs".parse().unwrap())
}

fn topic() -> PublishTarget {
    PublishTarget::Topic("news".parse().unwrap())
}

pub(super) fn publication(
    target: PublishTarget,
    payload: &'static [u8],
    key: Option<&str>,
) -> NewMessage {
    tests::message_with_key(target, Bytes::from_static(payload), key)
}

fn fanout_publication() -> NewMessage {
    publication(topic(), b"new content", Some("fanout"))
        .with_ttl(MessageTtl::try_from(60_000).unwrap())
}

pub(super) fn with_queue(path: &Path) -> SqliteMessageStore {
    let mut store = SqliteMessageStore::open(path).unwrap();
    store.create_namespace(&namespace()).unwrap();
    store
        .create_entity(&EntityKey::new(namespace(), jobs()))
        .unwrap();
    store
}

fn add_topic(store: &mut SqliteMessageStore) {
    store
        .create_entity(&EntityKey::new(namespace(), topic()))
        .unwrap();
    for name in ["audit", "search", "delivery"] {
        store
            .create_subscription(&tests::subscription("demo", "news", name, &["work.*"]))
            .unwrap();
    }
}

fn counts(db: &Connection) -> (i64, i64, i64) {
    db.query_row(
        "SELECT (SELECT count(*) FROM messages), (SELECT count(*) FROM deliveries),
                (SELECT count(*) FROM publish_deduplication)",
        [],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )
    .unwrap()
}

fn kill_at(path: &Path, point: CrashPoint) {
    let mut child = CrashProcess::checkpoint_child(path, point);
    child.wait_ready(point);
    child.kill();
}

pub(in crate::broker) fn run_child(path: &Path, point: CrashPoint) {
    match point {
        CrashPoint::AfterMessageInsert
        | CrashPoint::AfterFirstDeliveryInsert
        | CrashPoint::BeforePublishCommit => {
            let mut store = SqliteMessageStore::open(path).unwrap();
            store.publish(&namespace(), fanout_publication()).unwrap();
        }
        CrashPoint::AfterReceiveCommit
        | CrashPoint::AfterFirstBatchComplete
        | CrashPoint::AfterBatchCompleteCommit => {
            super::consume::crash_tests::run_child(path, point);
        }
        CrashPoint::AfterFirstGroupSavepoint | CrashPoint::AfterGroupCommit => {
            let store = SqliteMessageStore::open(path).unwrap();
            super::actor::run_crash_group(store, &namespace(), group_publications());
        }
        CrashPoint::BeforeMigrationCommit | CrashPoint::AfterMigrationCommit => {
            let local = std::env::var_os("SPOOL_TEST_LOCAL_INSTALLATION").is_some();
            SqliteMessageStore::open_profile(path, local).unwrap();
        }
        _ => panic!("no crash operation for {point:?}"),
    }
}

#[test]
#[ignore = "isolated crash process"]
fn crash_parent_local_installation_commits_seed_only_once() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("spool.db");
    for (point, seed_committed) in [
        (CrashPoint::BeforeMigrationCommit, false),
        (CrashPoint::AfterMigrationCommit, true),
    ] {
        let mut child = CrashProcess::checkpoint_child_with(&path, point, |command| {
            command.env("SPOOL_TEST_LOCAL_INSTALLATION", "1");
        });
        child.wait_ready(point);
        child.kill();
        let db = Connection::open(&path).unwrap();
        if seed_committed {
            assert_database_integrity(&db, LATEST_SCHEMA_VERSION);
        } else {
            let version: i64 = db.pragma_query_one(None, "user_version").unwrap();
            let integrity: String = db.pragma_query_one(None, "integrity_check").unwrap();
            assert_eq!(version, 0);
            assert_eq!(integrity, "ok");
        }
        let count: i64 = db
            .query_row(
                "SELECT count(*) FROM sqlite_schema WHERE name = 'local_installation'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(count, i64::from(seed_committed));
    }

    for _ in 0..2 {
        let store = SqliteMessageStore::open_profile(&path, true).unwrap();
        let count: i64 = store
            .connection
            .query_row(
                "SELECT (SELECT count(*) FROM queues WHERE namespace = 'default' AND name = 'jobs')
                      + (SELECT count(*) FROM auth_policy WHERE revision = 1)
                      + (SELECT count(*) FROM local_installation WHERE id = 1)",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(count, 3);
    }
}

#[test]
#[ignore = "isolated crash process"]
fn crash_parent_publish_rolls_back_uncommitted_fanout() {
    for point in [
        CrashPoint::AfterMessageInsert,
        CrashPoint::AfterFirstDeliveryInsert,
        CrashPoint::BeforePublishCommit,
    ] {
        for _ in 0..REPETITIONS {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("spool.db");
            let mut store = with_queue(&path);
            add_topic(&mut store);
            store
                .publish(
                    &namespace(),
                    publication(jobs(), b"existing", Some("existing")),
                )
                .unwrap();
            let original = tests::broker_data_snapshot(&store.connection);
            drop(store);

            kill_at(&path, point);

            let db = Connection::open(&path).unwrap();
            assert_database_integrity(&db, LATEST_SCHEMA_VERSION);
            assert_eq!(counts(&db), (1, 1, 1));
            assert_eq!(tests::broker_data_snapshot(&db), original);
            drop(db);

            let mut store = SqliteMessageStore::open(&path).unwrap();
            let PublishOutcome::Created(receipt) =
                store.publish(&namespace(), fanout_publication()).unwrap()
            else {
                panic!("uncommitted publication must be created on retry");
            };
            assert_eq!(receipt.delivery_count(), 3);
            assert_eq!(counts(&store.connection), (2, 4, 2));
            assert_eq!(
                tests::snapshot_rows(
                    &store.connection,
                    "SELECT subscription_name FROM deliveries WHERE target_name='news' ORDER BY subscription_name"
                ),
                ["audit", "delivery", "search"].map(|name| vec![Value::Text(name.into())])
            );
            assert_database_integrity(&store.connection, LATEST_SCHEMA_VERSION);
        }
        println!(
            "{point:?}: {REPETITIONS}/{REPETITIONS} rollbacks, integrity checks and successful fan-out retries"
        );
    }
}

fn group_publications() -> Vec<NewMessage> {
    [
        (b"first".as_slice(), "group-a"),
        (b"second", "group-b"),
        (b"conflict", "group-a"),
    ]
    .into_iter()
    .map(|(payload, key)| publication(topic(), payload, Some(key)))
    .collect()
}

#[test]
#[ignore = "isolated crash process"]
fn crash_parent_preserves_group_commit_atomicity() {
    for (point, committed) in [
        (CrashPoint::AfterFirstGroupSavepoint, false),
        (CrashPoint::AfterGroupCommit, true),
    ] {
        for _ in 0..REPETITIONS {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("spool.db");
            let mut store = with_queue(&path);
            add_topic(&mut store);
            store
                .publish(
                    &namespace(),
                    publication(jobs(), b"existing", Some("existing")),
                )
                .unwrap();
            let baseline = tests::broker_data_snapshot(&store.connection);
            drop(store);

            kill_at(&path, point);

            let db = Connection::open(&path).unwrap();
            assert_database_integrity(&db, LATEST_SCHEMA_VERSION);
            if committed {
                assert_eq!(counts(&db), (3, 7, 3));
                assert_eq!(tests::snapshot_rows(&db,
                    "SELECT deduplication_key, payload, subscription_name FROM messages m JOIN deliveries d
                     ON m.id=d.message_id WHERE m.target_name='news' ORDER BY deduplication_key, subscription_name"),
                    ["group-a", "group-b"].into_iter().zip([b"first".as_slice(), b"second"]).flat_map(|(key, payload)| {
                        ["audit", "delivery", "search"].map(|name| vec![
                            Value::Text(key.into()), Value::Blob(payload.to_vec()), Value::Text(name.into()),
                        ])
                    }).collect::<Vec<_>>());
            } else {
                assert_eq!(tests::broker_data_snapshot(&db), baseline);
            }
            drop(db);

            let mut store = SqliteMessageStore::open(&path).unwrap();
            let requests = group_publications();
            for message in &requests[..2] {
                let outcome = store.publish(&namespace(), message.clone()).unwrap();
                match (outcome, committed) {
                    (PublishOutcome::Created(receipt), false)
                    | (PublishOutcome::Existing(receipt), true) => {
                        assert_eq!(receipt.delivery_count(), 3);
                    }
                    (outcome, _) => panic!("unexpected recovered outcome {outcome:?}"),
                }
            }
            assert!(matches!(
                store.publish(&namespace(), requests[2].clone()),
                Err(super::StoreError::DeduplicationConflict)
            ));
            assert_eq!(counts(&store.connection), (3, 7, 3));
            assert_database_integrity(&store.connection, LATEST_SCHEMA_VERSION);
        }
        println!("{point:?}: {REPETITIONS}/{REPETITIONS} atomic groups and no premature responses");
    }
}

fn historic_data(db: &Connection) -> Vec<Vec<Vec<Value>>> {
    let mut snapshot = tests::broker_data_snapshot(db);
    for table in [
        "SELECT name FROM namespaces ORDER BY name",
        "SELECT id, namespace, application, secret_digest, created_at_unix_ms, revoked_at_unix_ms
         FROM api_keys ORDER BY id",
        "SELECT lease_owner_application FROM deliveries ORDER BY id",
    ] {
        snapshot.push(tests::snapshot_rows(db, table));
    }
    snapshot
}

fn schema(db: &Connection) -> Vec<Vec<Value>> {
    tests::snapshot_rows(
        db,
        "SELECT type, name, tbl_name, sql FROM sqlite_schema ORDER BY type, name",
    )
}

fn assert_upgraded(db: &Connection) {
    assert_database_integrity(db, LATEST_SCHEMA_VERSION);
    tests::assert_retention_indexes(db);
    assert_eq!(
        tests::snapshot_rows(db, "SELECT expires_at_unix_ms FROM api_keys ORDER BY id"),
        [vec![Value::Null]],
    );
    assert!(tests::snapshot_rows(db, "SELECT revision FROM auth_policy").is_empty());
    assert_eq!(
        tests::snapshot_rows(
            db,
            "SELECT name FROM pragma_table_info('deliveries') WHERE name='message_expires_at_unix_ms'"
        ),
        [vec![Value::Text("message_expires_at_unix_ms".into())]]
    );
    assert_eq!(
        tests::snapshot_rows(
            db,
            "SELECT type, name FROM sqlite_schema WHERE name IN (
            'deliveries_active_ttl', 'deliveries_exhausted', 'deliveries_check_ttl_insert',
            'deliveries_check_ttl_update', 'messages_sync_delivery_ttl') ORDER BY type, name"
        ),
        [
            ("index", "deliveries_active_ttl"),
            ("index", "deliveries_exhausted"),
            ("trigger", "deliveries_check_ttl_insert"),
            ("trigger", "deliveries_check_ttl_update"),
            ("trigger", "messages_sync_delivery_ttl"),
        ]
        .map(|(kind, name)| vec![Value::Text(kind.into()), Value::Text(name.into())])
    );
    assert_eq!(
        tests::snapshot_rows(
            db,
            "SELECT message_expires_at_unix_ms FROM deliveries ORDER BY id"
        ),
        [
            Value::Null,
            Value::Integer(61_000),
            Value::Integer(61_000),
            Value::Integer(61_000)
        ]
        .map(|value| vec![value])
    );
}

#[test]
#[ignore = "isolated crash process"]
fn crash_parent_preserves_schema_migration_atomicity() {
    assert_migration_atomicity(9, tests::version_nine_delivery_database);
    assert_migration_atomicity(10, tests::version_ten_delivery_database);
}

fn assert_migration_atomicity(version: i64, fixture: fn(&Path) -> Connection) {
    for (point, committed) in [
        (CrashPoint::BeforeMigrationCommit, false),
        (CrashPoint::AfterMigrationCommit, true),
    ] {
        for _ in 0..REPETITIONS {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("spool.db");
            let connection = fixture(&path);
            assert_eq!(
                connection
                    .query_row("PRAGMA journal_mode=WAL", [], |row| row.get::<_, String>(0))
                    .unwrap(),
                "wal"
            );
            let original_schema = schema(&connection);
            connection
                .execute(
                    "INSERT INTO api_keys (id, namespace, application, secret_digest, created_at_unix_ms)
                     VALUES ('AAAAAAAAAAAAAAAAAAAAAA', 'demo', 'worker', zeroblob(32), 1000)",
                    [],
                )
                .unwrap();
            let original_data = historic_data(&connection);
            drop(connection);

            kill_at(&path, point);

            // Observe the schema before SqliteMessageStore::open can migrate it.
            let db = Connection::open(&path).unwrap();
            if committed {
                assert_upgraded(&db);
            } else {
                assert_database_integrity(&db, version);
                assert_eq!(schema(&db), original_schema);
            }
            assert_eq!(historic_data(&db), original_data);
            drop(db);

            let store = SqliteMessageStore::open(&path).unwrap();
            assert_upgraded(&store.connection);
            assert_eq!(historic_data(&store.connection), original_data);
        }
        println!(
            "{point:?} from schema {version}: {REPETITIONS}/{REPETITIONS} consistent schemas and intact historical rows"
        );
    }
}
