use crate::broker::store::LATEST_SCHEMA_VERSION;
use bytes::Bytes;
use tokio::time::timeout;

use crate::broker::{
    delivery::LeaseSettlement,
    resource::{EntityKey, SubscriptionDefinition, SubscriptionKey},
};

use super::actor::start_message_store;
use super::*;

pub(super) const INITIAL_SCHEMA: &str = include_str!("migrations/001_initial.sql");
pub(super) const RESOURCE_SCHEMA: &str = include_str!("migrations/002_resources.sql");
pub(super) const PUBLISHING_SCHEMA: &str = include_str!("migrations/003_publishing.sql");
pub(super) const CONSUMPTION_SCHEMA: &str = include_str!("migrations/004_consumption.sql");
pub(super) const LEASE_RECOVERY_SCHEMA: &str = include_str!("migrations/005_lease_recovery.sql");
pub(super) const INSERT_HISTORICAL_MESSAGE: &str = "INSERT INTO messages (
        namespace, target_kind, target_name, subject, content_type, payload,
        headers_json, correlation_id, deduplication_key, accepted_at_unix_ms
    ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)";

pub(super) fn message(target: PublishTarget, payload: Bytes) -> NewMessage {
    message_with_key(target, payload, Some("work-check-123"))
}

pub(super) fn message_with_key(
    target: PublishTarget,
    payload: Bytes,
    key: Option<&str>,
) -> NewMessage {
    let headers =
        MessageHeaders::try_from_entries(vec![("source".into(), "veyra-api".into())]).unwrap();
    let metadata =
        MessageMetadata::try_new(headers, Some("request-42".into()), key.map(str::to_owned))
            .unwrap();

    NewMessage::try_new(
        target,
        "work.check_requested".parse().unwrap(),
        "application/octet-stream".parse().unwrap(),
        payload,
        metadata,
    )
    .unwrap()
}

#[test]
fn store_initializes_wal_and_schema_version() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("spool.db");

    let store = SqliteMessageStore::open(&path).unwrap();
    let connection = &store.connection;
    let journal_mode: String = connection.pragma_query_one(None, "journal_mode").unwrap();
    assert_eq!(journal_mode, "wal");
    for (setting, expected) in [
        ("synchronous", 2_i64),
        ("foreign_keys", 1),
        ("busy_timeout", 5000),
        ("user_version", LATEST_SCHEMA_VERSION),
    ] {
        let actual: i64 = connection.pragma_query_one(None, setting).unwrap();
        assert_eq!(actual, expected, "{setting}");
    }
    let table_exists: bool = connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'messages')",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!(table_exists);
    drop(store);

    let store = SqliteMessageStore::open(&path).unwrap();
    let version: i64 = store
        .connection
        .pragma_query_one(None, "user_version")
        .unwrap();
    assert_eq!(version, LATEST_SCHEMA_VERSION);
    drop(store);

    let connection = Connection::open(&path).unwrap();
    for unsupported in [-1, 99] {
        connection
            .pragma_update(None, "user_version", unsupported)
            .unwrap();
        assert!(matches!(
            SqliteMessageStore::open(&path),
            Err(StoreError::UnsupportedSchemaVersion { version }) if version == unsupported
        ));
        let version: i64 = connection.pragma_query_one(None, "user_version").unwrap();
        assert_eq!(version, unsupported);
    }
    let messages: i64 = connection
        .query_row("SELECT count(*) FROM messages", [], |row| row.get(0))
        .unwrap();
    assert_eq!(messages, 0);
}

#[test]
fn local_defaults_refuse_existing_configured_database() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("spool.db");
    let old_version = 16;
    let connection = database_at_version(&path, old_version);
    connection
        .execute("INSERT INTO namespaces(name) VALUES ('configured')", [])
        .unwrap();
    drop(connection);

    assert!(matches!(
        SqliteMessageStore::open_profile(&path, true),
        Err(StoreError::ExistingInstallationRequiresConfig)
    ));
    let connection = Connection::open(&path).unwrap();
    let version: i64 = connection.pragma_query_one(None, "user_version").unwrap();
    assert_eq!(version, old_version);
    drop(connection);

    let upgraded = SqliteMessageStore::open(&path).unwrap();
    let namespaces: String = upgraded
        .connection
        .query_row("SELECT group_concat(name) FROM namespaces", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(namespaces, "configured");
    drop(upgraded);
    assert!(matches!(
        SqliteMessageStore::open_profile(&path, true),
        Err(StoreError::ExistingInstallationRequiresConfig)
    ));
}

#[test]
fn failed_migration_rolls_back_schema_changes_and_keeps_version() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("spool.db");
    let mut connection = Connection::open(&path).unwrap();
    let tx = connection.transaction().unwrap();
    tx.execute_batch(INITIAL_SCHEMA).unwrap();
    // Migration 003 conflicts with this table after migration 002 has created its tables.
    tx.execute_batch(
        "CREATE TABLE deliveries (marker TEXT NOT NULL);
         INSERT INTO deliveries VALUES ('keep');",
    )
    .unwrap();
    tx.pragma_update(None, "user_version", 1).unwrap();
    tx.commit().unwrap();
    drop(connection);

    let Err(error) = SqliteMessageStore::open(&path) else {
        panic!("migration 003 must fail on the existing deliveries table");
    };
    assert!(matches!(&error, StoreError::Migration(_)), "{error}");
    assert!(
        error.to_string().contains("deliveries already exists"),
        "{error}"
    );

    let connection = Connection::open(&path).unwrap();
    let version: i64 = connection.pragma_query_one(None, "user_version").unwrap();
    assert_eq!(version, 1);
    let new_objects: i64 = connection.query_row(
        "SELECT COUNT(*) FROM sqlite_schema WHERE name IN
         ('queues', 'topics', 'subscriptions', 'subscription_filters', 'messages_publish_identity')",
        [],
        |row| row.get(0),
    ).unwrap();
    assert_eq!(new_objects, 0);
    let marker: String = connection
        .query_row("SELECT marker FROM deliveries", [], |row| row.get(0))
        .unwrap();
    assert_eq!(marker, "keep");
}

pub(in crate::broker) fn database_at_version(path: &Path, version: i64) -> Connection {
    let mut connection = Connection::open(path).unwrap();
    connection
        .pragma_update(None, "foreign_keys", true)
        .unwrap();
    let tx = connection.transaction().unwrap();
    for sql in &super::migrations::MIGRATIONS[..usize::try_from(version).unwrap()] {
        tx.execute_batch(sql).unwrap();
    }
    tx.pragma_update(None, "user_version", version).unwrap();
    tx.commit().unwrap();
    connection
}

fn version_six_database(path: &Path) -> Connection {
    let mut connection = Connection::open(path).unwrap();
    connection
        .pragma_update(None, "foreign_keys", true)
        .unwrap();
    let tx = connection.transaction().unwrap();
    for schema in [
        INITIAL_SCHEMA,
        RESOURCE_SCHEMA,
        PUBLISHING_SCHEMA,
        CONSUMPTION_SCHEMA,
        LEASE_RECOVERY_SCHEMA,
        include_str!("migrations/006_retry_and_ttl.sql"),
    ] {
        tx.execute_batch(schema).unwrap();
    }
    tx.pragma_update(None, "user_version", 6).unwrap();
    tx.commit().unwrap();
    connection
}

#[test]
fn store_migrates_v6_to_v7_registering_existing_namespaces() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("spool.db");
    let connection = version_six_database(&path);
    connection.execute_batch(
        "INSERT INTO queues VALUES ('veyra', 'work'), ('quantabudget', 'exports');
         INSERT INTO topics VALUES ('veyra', 'work'), ('integrations', 'events');
         INSERT INTO messages (
             id, namespace, target_kind, target_name, subject, content_type, payload,
             headers_json, accepted_at_unix_ms, deduplication_key, ttl_ms, expires_at_unix_ms
         ) VALUES
             (11, 'quantabudget', 'queue', 'exports', 'work.started', 'text/plain', X'01', '[]', 1000, 'export-11', 60000, 61000),
             (12, 'quantabudget', 'queue', 'exports', 'work.started', 'text/plain', X'02', '[]', 2000, NULL, NULL, NULL),
             (13, 'quantabudget', 'queue', 'exports', 'work.started', 'text/plain', X'03', '[]', 3000, NULL, NULL, NULL),
             (14, 'quantabudget', 'queue', 'exports', 'work.started', 'text/plain', X'04', '[]', 4000, NULL, NULL, NULL),
             (15, 'historical', 'topic', 'archive', 'work.started', 'text/plain', X'05', '[]', 5000, NULL, NULL, NULL);
         INSERT INTO deliveries (
             id, namespace, message_id, target_kind, target_name, state, attempt_count,
             available_at_unix_ms, lease_token, lease_expires_at_unix_ms, completed_at_unix_ms,
             dead_letter_reason, dead_lettered_at_unix_ms
         ) VALUES
             (21, 'quantabudget', 11, 'queue', 'exports', 'leased', 2, 1000, X'00112233445546778899AABBCCDDEEFF', 31000, NULL, NULL, NULL),
             (22, 'quantabudget', 12, 'queue', 'exports', 'available', 0, 2000, NULL, NULL, NULL, NULL, NULL),
             (23, 'quantabudget', 13, 'queue', 'exports', 'completed', 1, 3000, NULL, NULL, 3500, NULL, NULL),
             (24, 'quantabudget', 14, 'queue', 'exports', 'dead_lettered', 5, 4000, NULL, NULL, NULL, 'max_attempts', 4500);
         INSERT INTO publish_deduplication VALUES ('quantabudget', 'queue', 'exports', 'export-11', 11);",
    ).unwrap();

    let before = broker_data_snapshot(&connection);
    drop(connection);

    for _ in 0..2 {
        let store = SqliteMessageStore::open(&path).unwrap();
        let connection = &store.connection;
        assert_eq!(
            connection
                .pragma_query_one::<i64>(None, "user_version")
                .unwrap(),
            LATEST_SCHEMA_VERSION
        );
        let names = connection
            .prepare("SELECT name FROM namespaces ORDER BY name")
            .unwrap()
            .query_map([], |row| row.get::<_, String>(0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(
            names,
            ["historical", "integrations", "quantabudget", "veyra"]
        );
        assert_eq!(broker_data_snapshot(connection), before);
    }
}

const HISTORICAL_DELIVERIES: &str = "SELECT id, namespace, message_id, target_kind, target_name,
    subscription_name, queue_name, state, attempt_count, available_at_unix_ms, lease_token,
    lease_expires_at_unix_ms, completed_at_unix_ms, dead_letter_reason, dead_lettered_at_unix_ms
    FROM deliveries ORDER BY id";

pub(super) fn broker_data_snapshot(
    connection: &Connection,
) -> Vec<Vec<Vec<rusqlite::types::Value>>> {
    [
        "SELECT * FROM queues ORDER BY namespace, name",
        "SELECT * FROM topics ORDER BY namespace, name",
        "SELECT * FROM subscriptions ORDER BY namespace, topic_name, name",
        "SELECT * FROM subscription_filters ORDER BY namespace, topic_name, subscription_name, position",
        "SELECT id, namespace, target_kind, target_name, subject, content_type, payload, headers_json,
         correlation_id, deduplication_key, accepted_at_unix_ms, ttl_ms, expires_at_unix_ms
         FROM messages ORDER BY id",
        HISTORICAL_DELIVERIES,
        "SELECT * FROM publish_deduplication ORDER BY namespace, target_kind, target_name, deduplication_key",
    ]
    .into_iter()
    .map(|sql| snapshot_rows(connection, sql))
    .collect()
}

pub(super) fn snapshot_rows(
    connection: &Connection,
    sql: &str,
) -> Vec<Vec<rusqlite::types::Value>> {
    let mut statement = connection.prepare(sql).unwrap();
    let columns = statement.column_count();
    statement
        .query_map([], |row| (0..columns).map(|index| row.get(index)).collect())
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

#[test]
fn store_migrates_from_v7_without_changing_broker_data() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("spool.db");
    let mut connection = version_six_database(&path);
    let tx = connection.transaction().unwrap();
    tx.execute_batch(include_str!("migrations/007_namespaces.sql"))
        .unwrap();
    tx.pragma_update(None, "user_version", 7).unwrap();
    tx.execute_batch(
        "INSERT INTO namespaces VALUES ('demo');
         INSERT INTO queues VALUES ('demo', 'jobs');
         INSERT INTO topics VALUES ('demo', 'work');
         INSERT INTO subscriptions VALUES ('demo', 'work', 'audit');
         INSERT INTO subscription_filters VALUES ('demo', 'work', 'audit', 0, 'work.*');
         INSERT INTO messages (id, namespace, target_kind, target_name, subject, content_type, payload,
            headers_json, accepted_at_unix_ms, deduplication_key, ttl_ms, expires_at_unix_ms)
         VALUES (11, 'demo', 'queue', 'jobs', 'work.started', 'text/plain', X'0102', '[]', 1000, 'stable', 60000, 61000);
         INSERT INTO deliveries (id, namespace, message_id, target_kind, target_name, state, attempt_count,
            available_at_unix_ms, lease_token, lease_expires_at_unix_ms)
         VALUES (21, 'demo', 11, 'queue', 'jobs', 'leased', 2, 1000, zeroblob(16), 31000);
         INSERT INTO publish_deduplication VALUES ('demo', 'queue', 'jobs', 'stable', 11);",
    ).unwrap();
    tx.commit().unwrap();
    let before = broker_data_snapshot(&connection);
    let namespaces_sql = "SELECT * FROM namespaces ORDER BY name";
    let namespaces = snapshot_rows(&connection, namespaces_sql);
    drop(connection);

    let store = SqliteMessageStore::open(&path).unwrap();
    let connection = &store.connection;
    assert_eq!(
        connection
            .pragma_query_one::<i64>(None, "user_version")
            .unwrap(),
        LATEST_SCHEMA_VERSION
    );
    assert_eq!(broker_data_snapshot(connection), before);
    assert_eq!(snapshot_rows(connection, namespaces_sql), namespaces);
    assert!(snapshot_rows(connection, "SELECT * FROM api_keys").is_empty());

    let insert =
        "INSERT INTO api_keys (id, namespace, application, secret_digest, created_at_unix_ms)
                  VALUES (?1, ?2, ?3, zeroblob(?4), 1000)";
    for (id, namespace, application, bytes) in [
        ("AAAAAAAAAAAAAAAAAAAAAA", "unknown", "worker", 32),
        ("AAAAAAAAAAAAAAAAAAAAAA", "demo", "worker", 31),
        ("AAAAAAAAAAAAAAAAAAAAAB", "demo", "worker", 32),
        ("AAAAAAAAAAAAAAAAAAAAAA", "demo", "invalid..worker", 32),
    ] {
        let error = connection
            .execute(insert, rusqlite::params![id, namespace, application, bytes])
            .unwrap_err();
        assert_eq!(
            error.sqlite_error_code(),
            Some(rusqlite::ErrorCode::ConstraintViolation)
        );
    }
    assert!(snapshot_rows(connection, "SELECT * FROM api_keys").is_empty());
}

#[test]
fn namespace_migration_rolls_back_invalid_historical_names() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("spool.db");
    let connection = version_six_database(&path);
    connection
        .execute_batch("INSERT INTO queues VALUES ('veyra', 'jobs'), ('InvalidNamespace', 'jobs');")
        .unwrap();
    drop(connection);

    assert!(matches!(
        SqliteMessageStore::open(&path),
        Err(StoreError::Migration(_))
    ));

    let connection = Connection::open(&path).unwrap();
    assert_eq!(
        connection
            .pragma_query_one::<i64>(None, "user_version")
            .unwrap(),
        6
    );
    let queue_exists: bool = connection.query_row(
        "SELECT EXISTS (SELECT 1 FROM queues WHERE namespace = 'InvalidNamespace' AND name = 'jobs')",
        [],
        |row| row.get(0),
    ).unwrap();
    assert!(queue_exists);
    let new_objects: i64 = connection
        .query_row(
            "SELECT COUNT(*) FROM sqlite_schema WHERE name = 'namespaces' OR type = 'trigger'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(new_objects, 0);
}

#[test]
fn store_migrates_v1_to_v8_without_losing_messages() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("spool.db");
    let namespace: EntityName = "veyra".parse().unwrap();
    let expected = message(
        PublishTarget::Topic("work".parse().unwrap()),
        Bytes::from_static(&[0x00, 0xff, 0x80, 0x10]),
    );
    let mut connection = Connection::open(&path).unwrap();
    let tx = connection.transaction().unwrap();
    tx.execute_batch(INITIAL_SCHEMA).unwrap();
    tx.execute(
        INSERT_HISTORICAL_MESSAGE,
        rusqlite::params![
            namespace.as_str(),
            "topic",
            "work",
            "work.check_requested",
            "application/octet-stream",
            expected.payload().as_ref(),
            r#"[["source","veyra-api"]]"#,
            "request-42",
            "work-check-123",
            1_234_i64,
        ],
    )
    .unwrap();
    let id = MessageId::try_from(u64::try_from(tx.last_insert_rowid()).unwrap()).unwrap();
    tx.pragma_update(None, "user_version", 1).unwrap();
    tx.commit().unwrap();
    drop(connection);

    let store = SqliteMessageStore::open(&path).unwrap();
    let version: i64 = store
        .connection
        .pragma_query_one(None, "user_version")
        .unwrap();
    assert_eq!(version, LATEST_SCHEMA_VERSION);
    for table in [
        "messages",
        "queues",
        "topics",
        "subscriptions",
        "subscription_filters",
    ] {
        let exists: bool = store
            .connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = ?1)",
                [table],
                |row| row.get(0),
            )
            .unwrap();
        assert!(exists, "missing migrated table {table}");
    }
    let stored = store.get_message(&namespace, id).unwrap().unwrap();
    assert_eq!(stored.id(), id);
    assert_eq!(
        stored.accepted_at(),
        UNIX_EPOCH + Duration::from_millis(1_234)
    );
    assert!(stored.message() == &expected);
    assert!(
        store
            .get_message(&"quantabudget".parse().unwrap(), id)
            .unwrap()
            .is_none()
    );
    drop(store);

    let reopened = SqliteMessageStore::open(&path).unwrap();
    assert!(reopened.get_message(&namespace, id).unwrap().is_some());
}

#[test]
fn store_migrates_v2_to_v8_without_losing_existing_data() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("spool.db");
    let namespace: EntityName = "veyra".parse().unwrap();
    let topic: EntityName = "work".parse().unwrap();
    let expected = message(
        PublishTarget::Topic(topic.clone()),
        Bytes::from_static(&[0x00, 0xff, 0x80, 0x10]),
    );
    let mut connection = Connection::open(&path).unwrap();
    connection
        .pragma_update(None, "foreign_keys", "ON")
        .unwrap();
    let tx = connection.transaction().unwrap();
    tx.execute_batch(INITIAL_SCHEMA).unwrap();
    tx.execute_batch(RESOURCE_SCHEMA).unwrap();
    tx.execute_batch(
        "INSERT INTO queues VALUES ('veyra', 'exports');
         INSERT INTO topics VALUES ('veyra', 'work');
         INSERT INTO subscriptions VALUES ('veyra', 'work', 'audit');
         INSERT INTO subscription_filters VALUES ('veyra', 'work', 'audit', 0, '*');
         INSERT INTO subscription_filters VALUES ('veyra', 'work', 'audit', 1, 'work.*');",
    )
    .unwrap();
    tx.execute(
        INSERT_HISTORICAL_MESSAGE,
        rusqlite::params![
            namespace.as_str(),
            "topic",
            topic.as_str(),
            "work.check_requested",
            "application/octet-stream",
            expected.payload().as_ref(),
            r#"[["source","veyra-api"]]"#,
            "request-42",
            "work-check-123",
            1_234_i64,
        ],
    )
    .unwrap();
    let id = message_id_from_sql(tx.last_insert_rowid()).unwrap();
    tx.pragma_update(None, "user_version", 2).unwrap();
    tx.commit().unwrap();
    drop(connection);

    let mut store = SqliteMessageStore::open(&path).unwrap();
    let version: i64 = store
        .connection
        .pragma_query_one(None, "user_version")
        .unwrap();
    assert_eq!(version, LATEST_SCHEMA_VERSION);
    for sql in [
        "SELECT COUNT(*) FROM deliveries",
        "SELECT COUNT(*) FROM publish_deduplication",
    ] {
        let count: i64 = store
            .connection
            .query_row(sql, [], |row| row.get(0))
            .unwrap();
        assert_eq!(count, 0, "{sql}");
    }
    for target in [
        PublishTarget::Queue("exports".parse().unwrap()),
        PublishTarget::Topic(topic.clone()),
    ] {
        assert!(
            store
                .entity_exists(&EntityKey::new(namespace.clone(), target))
                .unwrap()
        );
    }
    assert_eq!(
        store.list_subscriptions(&namespace, &topic).unwrap(),
        [subscription("veyra", "work", "audit", &["*", "work.*"])]
    );
    let stored = store.get_message(&namespace, id).unwrap().unwrap();
    assert_eq!(stored.id(), id);
    assert_eq!(
        stored.accepted_at(),
        UNIX_EPOCH + Duration::from_millis(1_234)
    );
    assert!(stored.message() == &expected);
    drop(store);

    let reopened = SqliteMessageStore::open(&path).unwrap();
    assert!(reopened.get_message(&namespace, id).unwrap().is_some());
}

pub(super) fn subscription(
    namespace: &str,
    topic: &str,
    name: &str,
    patterns: &[&str],
) -> SubscriptionDefinition {
    let key = SubscriptionKey::new(
        namespace.parse().unwrap(),
        topic.parse().unwrap(),
        name.parse().unwrap(),
    );
    SubscriptionDefinition::try_new(
        key,
        patterns.iter().map(|pattern| (*pattern).into()).collect(),
    )
    .unwrap()
}

#[test]
fn broker_resources_are_unique_within_their_scope() {
    let directory = tempfile::tempdir().unwrap();
    let mut store = SqliteMessageStore::open(&directory.path().join("spool.db")).unwrap();
    let veyra: EntityName = "veyra".parse().unwrap();
    let quantabudget: EntityName = "quantabudget".parse().unwrap();
    let jobs: EntityName = "jobs".parse().unwrap();
    store.create_namespace(&veyra).unwrap();
    store.create_namespace(&quantabudget).unwrap();
    let veyra_queue = EntityKey::new(veyra.clone(), PublishTarget::Queue(jobs.clone()));
    let veyra_topic = EntityKey::new(veyra.clone(), PublishTarget::Topic(jobs.clone()));
    let quantabudget_queue =
        EntityKey::new(quantabudget.clone(), PublishTarget::Queue(jobs.clone()));
    let quantabudget_topic =
        EntityKey::new(quantabudget.clone(), PublishTarget::Topic(jobs.clone()));

    for key in [&veyra_queue, &veyra_topic, &quantabudget_queue] {
        assert!(!store.entity_exists(key).unwrap());
        store.create_entity(key).unwrap();
        assert!(store.entity_exists(key).unwrap());
    }
    assert!(matches!(
        store.create_entity(&veyra_queue),
        Err(StoreError::ResourceAlreadyExists)
    ));
    assert!(
        !store
            .entity_exists(&EntityKey::new(
                "unused".parse().unwrap(),
                PublishTarget::Queue("exports".parse().unwrap()),
            ))
            .unwrap()
    );
    assert!(!store.entity_exists(&quantabudget_topic).unwrap());
    assert!(matches!(
        store.create_subscription(&subscription(
            "quantabudget",
            "jobs",
            "notifications",
            &["*"]
        )),
        Err(StoreError::TopicNotFound)
    ));
    assert!(
        store
            .connection
            .execute(
                "INSERT INTO subscriptions (namespace, topic_name, name) VALUES (?1, ?2, ?3)",
                ["quantabudget", "jobs", "notifications"],
            )
            .is_err()
    );
    assert!(store.list_subscriptions(&veyra, &jobs).unwrap().is_empty());
    assert!(matches!(
        store.list_subscriptions(&quantabudget, &jobs),
        Err(StoreError::TopicNotFound)
    ));
}

#[test]
fn subscription_creation_is_atomic_and_invalid_data_is_rejected() {
    let directory = tempfile::tempdir().unwrap();
    let mut store = SqliteMessageStore::open(&directory.path().join("spool.db")).unwrap();
    let definition = subscription(
        "veyra",
        "work",
        "notifications",
        &["work.check_requested", "work.completed"],
    );
    let namespace = definition.key().namespace();
    let topic = definition.key().topic();
    store.create_namespace(namespace).unwrap();
    store
        .create_entity(&EntityKey::new(
            namespace.clone(),
            PublishTarget::Topic(topic.clone()),
        ))
        .unwrap();

    store
        .connection
        .execute_batch(
            "CREATE TEMP TRIGGER fail_second_filter
         BEFORE INSERT ON main.subscription_filters
         WHEN NEW.position = 1
         BEGIN
             SELECT RAISE(ABORT, 'simulated filter insertion failure');
         END;",
        )
        .unwrap();
    let error = store.create_subscription(&definition).unwrap_err();
    assert!(matches!(error, StoreError::WriteResource(_)));
    assert!(
        error
            .to_string()
            .contains("simulated filter insertion failure")
    );
    for sql in [
        "SELECT count(*) FROM subscriptions",
        "SELECT count(*) FROM subscription_filters",
    ] {
        let count: i64 = store
            .connection
            .query_row(sql, [], |row| row.get(0))
            .unwrap();
        assert_eq!(count, 0, "{sql}");
    }
    store
        .connection
        .execute_batch("DROP TRIGGER fail_second_filter;")
        .unwrap();

    store.create_subscription(&definition).unwrap();
    for (sql, invalid_field) in [
        (
            "UPDATE subscription_filters SET pattern = 'work.*.completed' WHERE position = 1",
            "subscription_filters",
        ),
        (
            "UPDATE subscription_filters SET pattern = 'work.completed', position = 2 WHERE position = 1",
            "subscription_filters.position",
        ),
        ("DELETE FROM subscription_filters", "subscription_filters"),
    ] {
        store.connection.execute(sql, []).unwrap();
        assert!(matches!(
            store.list_subscriptions(namespace, topic),
            Err(StoreError::InvalidStoredData { field, .. }) if field == invalid_field
        ));
    }
}

#[test]
fn stored_message_survives_database_reopen() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("spool.db");
    let namespace = "veyra".parse().unwrap();
    let other_namespace = "quantabudget".parse().unwrap();
    let mut previous_id = 0;
    SqliteMessageStore::open(&path)
        .unwrap()
        .create_namespace(&namespace)
        .unwrap();

    for target in [
        PublishTarget::Topic("work".parse().unwrap()),
        PublishTarget::Queue("exports".parse().unwrap()),
    ] {
        let expected = message(target, Bytes::from_static(&[0x00, 0xff, 0x80, 0x10]));
        let mut store = SqliteMessageStore::open(&path).unwrap();
        let inserted = store.insert_message(&namespace, expected.clone()).unwrap();
        let id = inserted.id();
        assert!(id.as_u64() > previous_id);
        previous_id = id.as_u64();
        let accepted_at = inserted.accepted_at();
        let sql_id = i64::try_from(id.as_u64()).unwrap();
        let persisted_headers: String = store
            .connection
            .query_row(
                "SELECT headers_json FROM messages WHERE id = ?1",
                [sql_id],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(persisted_headers, r#"[["source","veyra-api"]]"#);
        drop(store);

        let store = SqliteMessageStore::open(&path).unwrap();
        let loaded = store.get_message(&namespace, id).unwrap().unwrap();
        assert_eq!(loaded.id(), id);
        assert_eq!(loaded.accepted_at(), accepted_at);
        assert!(loaded.message() == &expected);
        assert!(store.get_message(&other_namespace, id).unwrap().is_none());
    }
}

#[test]
fn store_rejects_invalid_persisted_message_data() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("spool.db");
    let namespace = "veyra".parse().unwrap();
    let message = message(PublishTarget::Topic("work".parse().unwrap()), Bytes::new());
    let mut store = SqliteMessageStore::open(&path).unwrap();
    store.create_namespace(&namespace).unwrap();
    let stored = store.insert_message(&namespace, message).unwrap();
    let id = stored.id();
    let sql_id = i64::try_from(id.as_u64()).unwrap();

    store
        .connection
        .execute(
            "UPDATE messages SET subject = 'work..invalid' WHERE id = ?1",
            [sql_id],
        )
        .unwrap();
    let Err(error) = store.get_message(&namespace, id) else {
        panic!("an invalid persisted subject must fail reconstruction");
    };
    assert!(matches!(
        error,
        StoreError::InvalidStoredData {
            field: "subject",
            source: Some(MessageError::InvalidSubject),
        }
    ));
    assert_eq!(error.to_string(), "invalid stored data: subject");

    let duplicate_headers = r#"[["source","first"],["source","second"]]"#;
    store
        .connection
        .execute(
            "UPDATE messages SET subject = 'work.check_requested', headers_json = ?1 WHERE id = ?2",
            rusqlite::params![duplicate_headers, sql_id],
        )
        .unwrap();
    assert!(matches!(
        store.get_message(&namespace, id),
        Err(StoreError::InvalidStoredData {
            field: "headers_json",
            source: Some(MessageError::DuplicateHeader),
        })
    ));

    store
        .connection
        .execute(
            "UPDATE messages SET headers_json = ?1 WHERE id = ?2",
            rusqlite::params![r#"{"source":"veyra-api"}"#, sql_id],
        )
        .unwrap();
    assert!(matches!(
        store.get_message(&namespace, id),
        Err(StoreError::InvalidStoredData {
            field: "headers_json",
            source: None,
        })
    ));

    store.connection.execute("DROP TABLE messages", []).unwrap();
    let Err(error) = store.get_message(&namespace, id) else {
        panic!("reading from a missing messages table must fail");
    };
    assert!(matches!(&error, StoreError::Read(_)));
    assert!(
        error
            .to_string()
            .starts_with("failed to read message from SQLite:")
    );
    assert!(
        std::error::Error::source(&error)
            .unwrap()
            .is::<rusqlite::Error>()
    );
}

#[test]
fn message_store_actor_handles_concurrent_commands_and_shuts_down() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let shutdown = runtime.block_on(async {
        let deadline = Duration::from_secs(10);
        let directory = tempfile::tempdir().unwrap();
        let invalid_path = directory.path().join("missing").join("spool.db");
        let Err(error) = timeout(deadline, start_message_store(invalid_path.clone()))
            .await
            .expect("startup failure timed out")
        else {
            panic!("startup without a parent directory must fail");
        };
        assert!(matches!(&error, StoreError::Open { path, .. } if path == &invalid_path));
        assert!(
            error
                .to_string()
                .contains(&invalid_path.display().to_string())
        );
        assert!(
            std::error::Error::source(&error)
                .unwrap()
                .is::<rusqlite::Error>()
        );

        let (handle, worker) = timeout(
            deadline,
            start_message_store(directory.path().join("spool.db")),
        )
        .await
        .expect("startup timed out")
        .unwrap();
        let namespace: EntityName = "veyra".parse().unwrap();
        handle.create_namespace(namespace.clone()).await.unwrap();
        let topic = message(
            PublishTarget::Topic("work".parse().unwrap()),
            Bytes::from_static(b"topic"),
        );
        let queue = message(
            PublishTarget::Queue("exports".parse().unwrap()),
            Bytes::from_static(b"queue"),
        );

        let topic_handle = handle.clone();
        let topic_namespace = namespace.clone();
        let topic_task =
            tokio::spawn(async move { topic_handle.insert_message(topic_namespace, topic).await });
        let queue_handle = handle.clone();
        let queue_namespace = namespace.clone();
        let queue_task =
            tokio::spawn(async move { queue_handle.insert_message(queue_namespace, queue).await });
        let (topic, queue) = timeout(deadline, async { tokio::join!(topic_task, queue_task) })
            .await
            .expect("concurrent inserts timed out");
        let topic = topic.unwrap().unwrap();
        let queue = queue.unwrap().unwrap();
        assert_ne!(topic.id(), queue.id());
        let topic_id = topic.id();

        for inserted in [topic, queue] {
            let loaded = timeout(
                deadline,
                handle.get_message(namespace.clone(), inserted.id()),
            )
            .await
            .expect("message lookup timed out")
            .unwrap()
            .unwrap();
            assert_eq!(loaded.id(), inserted.id());
            assert!(loaded.message() == inserted.message());
        }
        let missing = timeout(
            deadline,
            handle.get_message("quantabudget".parse().unwrap(), topic_id),
        )
        .await
        .expect("namespace lookup timed out")
        .unwrap();
        assert!(missing.is_none());

        drop(handle);
        timeout(deadline, worker.join()).await
    });
    // A timed-out join can leave a blocking task running until the worker exits.
    runtime.shutdown_timeout(Duration::from_secs(1));
    shutdown
        .expect("storage worker shutdown timed out")
        .unwrap();
}

#[test]
fn message_store_actor_serializes_resource_creation() {
    let directory = tempfile::tempdir().unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let results =
        runtime.block_on(async {
            let deadline = Duration::from_secs(10);
            let (handle, worker) = timeout(
                deadline,
                start_message_store(directory.path().join("spool.db")),
            )
            .await
            .expect("storage worker startup timed out")
            .unwrap();
            let definition = subscription(
                "veyra",
                "work",
                "integrations",
                &["work.*", "work.check_requested"],
            );
            let namespace = definition.key().namespace().clone();
            let topic = definition.key().topic().clone();
            let key = EntityKey::new(namespace.clone(), PublishTarget::Topic(topic.clone()));

            timeout(deadline, async {
                handle.create_namespace(namespace.clone()).await.unwrap();
                assert!(!handle.entity_exists(key.clone()).await.unwrap());
                handle.create_entity(key.clone()).await.unwrap();
                assert!(handle.entity_exists(key).await.unwrap());

                let first_handle = handle.clone();
                let first_definition = definition.clone();
                let first = tokio::spawn(async move {
                    first_handle.create_subscription(first_definition).await
                });
                let second_handle = handle.clone();
                let second_definition = definition.clone();
                let second = tokio::spawn(async move {
                    second_handle.create_subscription(second_definition).await
                });
                let (first, second) = tokio::join!(first, second);
                assert!(matches!(
                    (first.unwrap(), second.unwrap()),
                    (Ok(()), Err(StoreError::ResourceAlreadyExists))
                        | (Err(StoreError::ResourceAlreadyExists), Ok(()))
                ));
                assert_eq!(
                    handle.list_subscriptions(namespace, topic).await.unwrap(),
                    [definition]
                );
            })
            .await
            .expect("resource commands timed out");

            drop(handle);
            timeout(deadline, worker.join()).await
        });
    runtime.shutdown_timeout(Duration::from_secs(1));
    results.expect("storage worker shutdown timed out").unwrap();
}

#[test]
fn store_migrates_from_v8_preserving_existing_deliveries() {
    use crate::broker::security::{
        ApiKey, ApiKeyIdentity, Principal,
        authorization::{AuthorizationPolicy, ConsumerAccess},
    };

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("spool.db");
    let (connection, token) = version_eight_delivery_database(&path);
    let before = broker_data_snapshot(&connection);
    drop(connection);

    let mut store = SqliteMessageStore::open(&path).unwrap();
    assert_eq!(
        store
            .connection
            .pragma_query_one::<i64>(None, "user_version")
            .unwrap(),
        LATEST_SCHEMA_VERSION
    );
    assert_eq!(broker_data_snapshot(&store.connection), before);
    assert_eq!(
        snapshot_rows(
            &store.connection,
            "SELECT lease_owner_application FROM deliveries ORDER BY id"
        ),
        vec![vec![rusqlite::types::Value::Null]; 4]
    );

    let namespace: EntityName = "demo".parse().unwrap();
    let queue = crate::broker::delivery::DeliveryTarget::Queue("jobs".parse().unwrap());
    let policy = AuthorizationPolicy::parse(
        br#"
        [[applications]]
        namespace = "demo"
        application = "worker"
        consume = ["queue:jobs"]
    "#,
    )
    .unwrap();
    let principal = Principal::ApiKey(ApiKeyIdentity {
        namespace: namespace.clone(),
        application: "worker".parse().unwrap(),
        key_id: ApiKey::generate().unwrap().id(),
        expires_at: None,
    });
    let access = policy.consumer_access(&principal, &namespace).unwrap();
    let id = delivery_id_from_sql(2).unwrap();
    let at = |ms| UNIX_EPOCH + Duration::from_millis(ms);
    assert!(matches!(
        store.complete_with_clock(
            &access,
            &LeaseSettlement::new(namespace.clone(), id, token),
            || at(2000)
        ),
        Err(StoreError::LeaseLost)
    ));
    assert_eq!(broker_data_snapshot(&store.connection), before);
    let recovered = store
        .receive_batch_with_clock(&ConsumerAccess::Trusted, &namespace, &queue, 1, || {
            at(40_000)
        })
        .unwrap();
    assert_eq!(recovered.deliveries[0].id(), id);
    assert_eq!(recovered.deliveries[0].attempt_count().get(), 2);
    assert_ne!(recovered.deliveries[0].lease().token(), token);
}

fn version_eight_delivery_database(
    path: &Path,
) -> (Connection, crate::broker::delivery::LeaseToken) {
    let mut connection = version_six_database(path);
    let tx = connection.transaction().unwrap();
    tx.execute_batch(include_str!("migrations/007_namespaces.sql"))
        .unwrap();
    tx.execute_batch(include_str!("migrations/008_api_keys.sql"))
        .unwrap();
    tx.pragma_update(None, "user_version", 8).unwrap();
    let token = crate::broker::delivery::LeaseToken::generate();
    tx.execute_batch(
        "INSERT INTO namespaces VALUES ('demo');
         INSERT INTO queues VALUES ('demo', 'jobs');
         INSERT INTO messages
             (id, namespace, target_kind, target_name, subject, content_type, payload, headers_json, accepted_at_unix_ms)
         VALUES (1, 'demo', 'queue', 'jobs', 'work.started', 'text/plain', X'01', '[]', 1000),
                (2, 'demo', 'queue', 'jobs', 'work.started', 'text/plain', X'02', '[]', 1000),
                (3, 'demo', 'queue', 'jobs', 'work.started', 'text/plain', X'03', '[]', 1000),
                (4, 'demo', 'queue', 'jobs', 'work.started', 'text/plain', X'04', '[]', 1000);
         INSERT INTO deliveries
             (id, namespace, message_id, target_kind, target_name, state, attempt_count, available_at_unix_ms,
              completed_at_unix_ms, dead_letter_reason, dead_lettered_at_unix_ms)
         VALUES (1, 'demo', 1, 'queue', 'jobs', 'available', 0, 90000, NULL, NULL, NULL),
                (3, 'demo', 3, 'queue', 'jobs', 'completed', 1, 1000, 1100, NULL, NULL),
                (4, 'demo', 4, 'queue', 'jobs', 'dead_lettered', 5, 1000, NULL, 'max_attempts', 2000);",
    ).unwrap();
    tx.execute(
        "INSERT INTO deliveries
             (id, namespace, message_id, target_kind, target_name, state, attempt_count, available_at_unix_ms,
              lease_token, lease_expires_at_unix_ms)
         VALUES (2, 'demo', 2, 'queue', 'jobs', 'leased', 1, 1000, ?1, 31000)",
        [token.as_bytes().as_slice()],
    ).unwrap();
    tx.commit().unwrap();
    (connection, token)
}

#[test]
fn migration_010_backfills_delivery_expiration() {
    use rusqlite::types::Value::{Integer, Null, Text};

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("spool.db");
    let connection = version_nine_delivery_database(&path);
    let before = broker_data_snapshot(&connection);
    drop(connection);

    let store = SqliteMessageStore::open(&path).unwrap();
    assert_eq!(
        store
            .connection
            .pragma_query_one::<i64>(None, "user_version")
            .unwrap(),
        LATEST_SCHEMA_VERSION
    );
    assert_eq!(broker_data_snapshot(&store.connection), before);
    assert_eq!(
        snapshot_rows(
            &store.connection,
            "SELECT lease_owner_application, message_expires_at_unix_ms FROM deliveries ORDER BY id"
        ),
        [
            vec![Null, Null],
            vec![Text("worker".into()), Integer(61_000)],
            vec![Null, Integer(61_000)],
            vec![Null, Integer(61_000)],
        ],
    );
}

pub(super) fn version_nine_delivery_database(path: &Path) -> Connection {
    let (mut connection, _) = version_eight_delivery_database(path);
    let tx = connection.transaction().unwrap();
    tx.execute_batch(include_str!("migrations/009_lease_ownership.sql"))
        .unwrap();
    tx.execute_batch(
        "UPDATE messages SET ttl_ms = 60000, expires_at_unix_ms = 61000 WHERE id <> 1;
         UPDATE deliveries SET lease_owner_application = 'worker' WHERE state = 'leased';",
    )
    .unwrap();
    tx.pragma_update(None, "user_version", 9).unwrap();
    tx.commit().unwrap();
    connection
}

pub(super) fn version_ten_delivery_database(path: &Path) -> Connection {
    let mut connection = version_nine_delivery_database(path);
    let tx = connection.transaction().unwrap();
    tx.execute_batch(include_str!("migrations/010_recovery_indexes.sql"))
        .unwrap();
    tx.execute_batch(
        "UPDATE messages SET deduplication_key = 'original' WHERE id = 1;
         INSERT INTO publish_deduplication VALUES ('demo', 'queue', 'jobs', 'original', 1);",
    )
    .unwrap();
    tx.pragma_update(None, "user_version", 10).unwrap();
    tx.commit().unwrap();
    connection
}

pub(super) fn assert_retention_indexes(connection: &Connection) {
    use rusqlite::types::Value::Text;

    for (query, columns) in [
        (
            "SELECT name FROM pragma_index_info('messages_by_namespace_id') ORDER BY seqno",
            &["namespace", "id"][..],
        ),
        (
            "SELECT name FROM pragma_index_info('deduplication_by_message') ORDER BY seqno",
            &["message_id", "namespace", "target_kind", "target_name"][..],
        ),
        (
            "SELECT name FROM pragma_index_info('deliveries_by_message') ORDER BY seqno",
            &["message_id", "namespace", "target_kind", "target_name"][..],
        ),
        (
            "SELECT name FROM pragma_index_info('messages_publish_identity') ORDER BY seqno",
            &["namespace", "target_kind", "target_name", "id"][..],
        ),
    ] {
        let expected: Vec<_> = columns
            .iter()
            .map(|column| vec![Text((*column).into())])
            .collect();
        assert_eq!(snapshot_rows(connection, query), expected);
    }
}

#[test]
fn migration_011_preserves_schema_ten_data_and_reopens() {
    use crate::broker::crash_support::assert_database_integrity;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("spool.db");
    let db = version_ten_delivery_database(&path);
    assert_database_integrity(&db, 10);
    let deliveries = "SELECT id, namespace, message_id, target_kind, target_name, subscription_name,
        queue_name, state, attempt_count, available_at_unix_ms, lease_token, lease_expires_at_unix_ms,
        completed_at_unix_ms, dead_lettered_at_unix_ms, dead_letter_reason, lease_owner_application,
        message_expires_at_unix_ms FROM deliveries ORDER BY id";
    let before = broker_data_snapshot(&db);
    let deliveries_before = snapshot_rows(&db, deliveries);
    drop(db);

    for _ in 0..2 {
        let store = SqliteMessageStore::open(&path).unwrap();
        let db = &store.connection;
        assert_database_integrity(db, LATEST_SCHEMA_VERSION);
        assert_retention_indexes(db);
        assert_eq!(broker_data_snapshot(db), before);
        assert_eq!(snapshot_rows(db, deliveries), deliveries_before);
    }
}

#[test]
fn migration_012_preserves_existing_broker_data_and_adds_administration() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("spool.db");
    let db = version_ten_delivery_database(&path);
    db.execute_batch(include_str!("migrations/011_retention_indexes.sql"))
        .unwrap();
    db.pragma_update(None, "user_version", 11).unwrap();
    let before = broker_data_snapshot(&db);
    let deliveries = "SELECT id, namespace, message_id, target_kind, target_name, subscription_name,
        queue_name, state, attempt_count, available_at_unix_ms, lease_token, lease_expires_at_unix_ms,
        completed_at_unix_ms, dead_lettered_at_unix_ms, dead_letter_reason, lease_owner_application,
        message_expires_at_unix_ms FROM deliveries ORDER BY id";
    let deliveries_before = snapshot_rows(&db, deliveries);
    drop(db);

    let store = SqliteMessageStore::open(&path).unwrap();
    let db = &store.connection;
    crate::broker::crash_support::assert_database_integrity(db, LATEST_SCHEMA_VERSION);
    assert_eq!(broker_data_snapshot(db), before);
    assert_eq!(snapshot_rows(db, deliveries), deliveries_before);
    for sql in [
        "SELECT * FROM admin_roles",
        "SELECT * FROM admin_config",
        "SELECT * FROM admin_audit",
        "SELECT * FROM admin_redrives",
    ] {
        assert!(snapshot_rows(db, sql).is_empty());
    }
}

#[test]
fn migration_013_keeps_previously_redriven_dead_letters_visible() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("spool.db");
    let db = version_ten_delivery_database(&path);
    db.execute_batch(include_str!("migrations/011_retention_indexes.sql"))
        .unwrap();
    db.execute_batch(include_str!("migrations/012_administration.sql"))
        .unwrap();
    db.execute("INSERT INTO admin_redrives VALUES (4,1,1)", [])
        .unwrap();
    db.pragma_update(None, "user_version", 12).unwrap();
    drop(db);

    let store = SqliteMessageStore::open(&path).unwrap();
    let db = &store.connection;
    crate::broker::crash_support::assert_database_integrity(db, LATEST_SCHEMA_VERSION);
    assert_eq!(
        db.query_row(
            "SELECT source_delivery,message_id,delivery_id,removed_at_ms FROM admin_redrives",
            [],
            |row| Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, i64>(2)?,
                row.get::<_, Option<i64>>(3)?
            )),
        )
        .unwrap(),
        (4, 1, 1, None)
    );
    assert_eq!(
        db.query_row(
            include_str!("scripts/list_dead_letters.sql"),
            rusqlite::params!["demo", "queue", "jobs", None::<String>, 16],
            |row| row.get::<_, i64>(0),
        )
        .unwrap(),
        4
    );
}

#[test]
fn migration_18_preserves_schema_17_messages_leases_and_receipts() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("spool.db");
    let connection = database_at_version(&path, 17);
    connection.execute_batch(
        "INSERT INTO namespaces(name) VALUES ('demo');
         INSERT INTO queues(namespace,name) VALUES ('demo','jobs');
         INSERT INTO messages(namespace,target_kind,target_name,subject,content_type,payload,
             headers_json,accepted_at_unix_ms,ttl_ms,expires_at_unix_ms,deduplication_key)
         VALUES ('demo','queue','jobs','jobs.test','text/plain',X'00','[]',10000,5000,15000,'stable');
         INSERT INTO deliveries(namespace,message_id,target_kind,target_name,state,attempt_count,
             available_at_unix_ms,message_expires_at_unix_ms,lease_token,lease_expires_at_unix_ms,lease_owner_application)
         VALUES ('demo',1,'queue','jobs','leased',1,10000,15000,zeroblob(16),15000,'worker');
         INSERT INTO publish_deduplication VALUES ('demo','queue','jobs','stable',1);
         INSERT INTO amqp_publish_receipts
             VALUES ('legacy-receipt','demo','worker','queue','jobs',1,10000,1,1,40000);"
    ).unwrap();
    let original = broker_data_snapshot(&connection);
    let extra_state = "SELECT message_expires_at_unix_ms, lease_owner_application FROM deliveries";
    let lease = snapshot_rows(&connection, extra_state);
    drop(connection);

    let upgraded = SqliteMessageStore::open(&path).unwrap();
    assert_eq!(broker_data_snapshot(&upgraded.connection), original);
    assert_eq!(snapshot_rows(&upgraded.connection, extra_state), lease);
    assert_eq!(
        snapshot_rows(&upgraded.connection, "SELECT id FROM amqp_publish_receipts").len(),
        1,
    );
    let ns = "demo".parse().unwrap();
    let message = upgraded
        .get_message(&ns, message_id_from_sql(1).unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(message.message().scheduled_at_unix_ms(), None);
    crate::broker::crash_support::assert_database_integrity(
        &upgraded.connection,
        LATEST_SCHEMA_VERSION,
    );
}

#[test]
fn migration_020_starts_existing_targets_active_and_preserves_delivery_deadlines() {
    use crate::broker::{delivery::DeliveryTarget, security::authorization::ConsumerAccess};

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("broker.db");
    let connection = database_at_version(&path, 19);
    connection.execute_batch(
        "INSERT INTO namespaces(name) VALUES ('demo');
         INSERT INTO queues(namespace,name) VALUES ('demo','jobs');
         INSERT INTO messages(namespace,target_kind,target_name,subject,content_type,payload,
             headers_json,accepted_at_unix_ms,scheduled_at_unix_ms,ttl_ms,acceptance_expires_at_unix_ms)
         VALUES ('demo','queue','jobs','jobs.test','text/plain',X'00','[]',10000,15000,5000,15000);
         INSERT INTO deliveries(namespace,message_id,target_kind,target_name,state,attempt_count,
             available_at_unix_ms,message_expires_at_unix_ms)
         VALUES ('demo',1,'queue','jobs','available',0,15000,20000);"
    ).unwrap();
    let before = broker_data_snapshot(&connection);
    drop(connection);

    let mut store = SqliteMessageStore::open(&path).unwrap();
    assert_eq!(broker_data_snapshot(&store.connection), before);
    let namespace = "demo".parse().unwrap();
    let target = DeliveryTarget::Queue("jobs".parse().unwrap());
    assert!(!store.delivery_state(&namespace, &target).unwrap().paused);
    let at = |ms| std::time::UNIX_EPOCH + std::time::Duration::from_millis(ms);
    let early = store
        .receive_batch_with_clock(&ConsumerAccess::Trusted, &namespace, &target, 1, || {
            at(14_999)
        })
        .unwrap();
    assert_eq!(early.next_wakeup_at_unix_ms, Some(15_000));
    let due = store
        .receive_batch_with_clock(&ConsumerAccess::Trusted, &namespace, &target, 1, || {
            at(15_000)
        })
        .unwrap();
    assert_eq!(due.deliveries[0].lease().expires_at(), at(20_000));
    crate::broker::crash_support::assert_database_integrity(
        &store.connection,
        LATEST_SCHEMA_VERSION,
    );
}

#[test]
fn migration_021_preserves_history_and_leaves_existing_namespaces_disabled() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("broker.db");
    let db = database_at_version(&path, 20);
    db.execute_batch("INSERT INTO namespaces(name) VALUES ('demo');
        INSERT INTO queues(namespace,name) VALUES ('demo','jobs');
        INSERT INTO messages(namespace,target_kind,target_name,subject,content_type,payload,headers_json,accepted_at_unix_ms)
        VALUES ('demo','queue','jobs','jobs.test','text/plain',X'00','[]',1);
        INSERT INTO deliveries(namespace,message_id,target_kind,target_name,state,attempt_count,available_at_unix_ms,completed_at_unix_ms)
        VALUES ('demo',1,'queue','jobs','completed',1,1,2);").unwrap();
    let before = broker_data_snapshot(&db);
    drop(db);
    let mut store = SqliteMessageStore::open(&path).unwrap();
    let policy = store.retention_policy(&"demo".parse().unwrap()).unwrap();
    assert_eq!((policy.enabled, policy.retention_days), (false, 30));
    assert!(policy.revision > 0);
    store.retention_tick(1_800_000_000_000).unwrap();
    assert_eq!(broker_data_snapshot(&store.connection), before);
}

#[test]
fn migration_022_preserves_active_leases_without_inventing_attempts() {
    use crate::broker::{delivery::LeaseToken, security::authorization::ConsumerAccess};
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("store.db");
    let db = database_at_version(&path, 5);
    db.execute_batch("INSERT INTO queues(namespace,name) VALUES ('demo','jobs');
        INSERT INTO messages(namespace,target_kind,target_name,subject,content_type,payload,headers_json,accepted_at_unix_ms)
        VALUES ('demo','queue','jobs','jobs.test','text/plain',X'00','[]',1), ('demo','queue','jobs','jobs.test','text/plain',X'00','[]',1);
        INSERT INTO deliveries(namespace,message_id,target_kind,target_name,state,attempt_count,available_at_unix_ms,lease_token,lease_expires_at_unix_ms)
        VALUES ('demo',1,'queue','jobs','leased',2,1,X'00112233445546778899AABBCCDDEEFF',31000),
            ('demo',2,'queue','jobs','leased',6,1,X'FF112233445566778899AABBCCDDEE00',31000);").unwrap();
    drop(db);
    let mut store = SqliteMessageStore::open(&path).unwrap();
    let token = LeaseToken::try_from_wire("00112233-4455-4677-8899-aabbccddeeff").unwrap();
    let settlement = LeaseSettlement::new(
        "demo".parse().unwrap(),
        delivery_id_from_sql(1).unwrap(),
        token,
    );
    store
        .complete_with_clock(&ConsumerAccess::Trusted, &settlement, || {
            UNIX_EPOCH + Duration::from_secs(2)
        })
        .unwrap();
    let page = serde_json::json!(
        history::read(&mut store.connection, "demo", history::Lookup::Delivery(1))
            .unwrap()
            .unwrap()
    );
    let d = &page["deliveries"][0];
    assert_eq!(d["partial"], true);
    assert_eq!(d["attempts"].as_array().unwrap().len(), 1);
    let a = &d["attempts"][0];
    assert_eq!(a["attempt"], 2);
    assert!(a["startedAtMs"].is_null() && a["transport"].is_null());
    assert_eq!(a["outcome"], "completed");
    assert_eq!(a["finishedAtMs"], 2000);

    // Prior to schema 006 the sixth reservation was still valid.
    let queue = crate::broker::delivery::DeliveryTarget::Queue("jobs".parse().unwrap());
    assert!(
        store
            .receive(&"demo".parse().unwrap(), &queue)
            .unwrap()
            .is_none()
    );
    let page = serde_json::json!(
        history::read(&mut store.connection, "demo", history::Lookup::Delivery(2))
            .unwrap()
            .unwrap()
    );
    let d = &page["deliveries"][0];
    assert_eq!(d["partial"], true);
    assert_eq!(d["deadLetterReason"], "max_attempts");
    assert_eq!(d["attempts"].as_array().unwrap().len(), 1);
    assert_eq!(d["attempts"][0]["attempt"], 6);
    assert_eq!(d["attempts"][0]["failure"], "lease_expired");
}

#[test]
fn migration_023_preserves_retries_and_seeds_both_target_kinds() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("broker.db");
    let db = database_at_version(&path, 22);
    db.execute_batch(
        "INSERT INTO namespaces(name) VALUES ('demo');
         INSERT INTO queues(namespace,name) VALUES ('demo','jobs');
         INSERT INTO topics(namespace,name) VALUES ('demo','jobs');
         INSERT INTO subscriptions(namespace,topic_name,name) VALUES ('demo','jobs','mail');
         INSERT INTO messages(namespace,target_kind,target_name,subject,content_type,payload,headers_json,accepted_at_unix_ms)
         VALUES ('demo','queue','jobs','jobs.test','text/plain',X'00','[]',1);
         INSERT INTO deliveries(namespace,message_id,target_kind,target_name,state,attempt_count,available_at_unix_ms)
         VALUES ('demo',1,'queue','jobs','available',1,1400);
         INSERT INTO delivery_attempts VALUES (1,1,100,'worker','amqp',30100,1,2,90,400,'retry','abandoned',1000);"
    ).unwrap();
    let sql = "SELECT * FROM delivery_attempts";
    let before = snapshot_rows(&db, sql);
    drop(db);

    let mut store = SqliteMessageStore::open(&path).unwrap();
    assert_eq!(snapshot_rows(&store.connection, sql), before);
    assert!(snapshot_rows(&store.connection, "PRAGMA foreign_key_check").is_empty());
    let ns = "demo".parse().unwrap();
    let custom = crate::broker::retry::RetryPolicy::new(5000, 20, 60000, 1).unwrap();
    for target in [
        crate::broker::delivery::DeliveryTarget::Queue("jobs".parse().unwrap()),
        crate::broker::delivery::DeliveryTarget::Subscription {
            topic: "jobs".parse().unwrap(),
            subscription: "mail".parse().unwrap(),
        },
    ] {
        store.set_test_retry(&ns, &target, custom);
    }
    let page = serde_json::json!(
        history::read(&mut store.connection, "demo", history::Lookup::Delivery(1))
            .unwrap()
            .unwrap()
    );
    let row = &page["deliveries"][0];
    assert_eq!(
        row["retryPolicy"],
        serde_json::json!(crate::broker::store::retry_policy::RetrySettings::from(
            crate::broker::retry::RetryPolicy::default()
        ))
    );
    assert_eq!(row["partial"], false);
    assert_eq!(row["attempts"][0]["releases"], 2);
    assert_eq!(row["attempts"][0]["retryDelayMs"], 1000);
}

#[test]
fn migration_024_preserves_dead_letters_redrives_and_active_leases() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.db");
    let db = database_at_version(&path, 23);
    db.execute_batch(
        "INSERT INTO namespaces(name) VALUES ('demo');
         INSERT INTO queues(namespace,name) VALUES ('demo','jobs');
         INSERT INTO messages(namespace,target_kind,target_name,subject,content_type,payload,headers_json,accepted_at_unix_ms)
         VALUES ('demo','queue','jobs','jobs.test','text/plain',X'00','[]',1),
                ('demo','queue','jobs','jobs.test','text/plain',X'00','[]',1),
                ('demo','queue','jobs','jobs.test','text/plain',X'00','[]',1);
         INSERT INTO deliveries(namespace,message_id,target_kind,target_name,state,attempt_count,
            available_at_unix_ms,dead_letter_reason,dead_lettered_at_unix_ms,retry_max_attempts)
         VALUES ('demo',1,'queue','jobs','dead_lettered',1,1,'max_attempts',200,1),
                ('demo',2,'queue','jobs','dead_lettered',0,1,'ttl_expired',1001,5);
         UPDATE messages SET ttl_ms=1000,acceptance_expires_at_unix_ms=1001 WHERE id=2;
         INSERT INTO deliveries(namespace,message_id,target_kind,target_name,state,attempt_count,
            available_at_unix_ms,lease_token,lease_owner_application,lease_expires_at_unix_ms)
         VALUES ('demo',3,'queue','jobs','leased',1,300,zeroblob(16),'worker',30300);
         INSERT INTO delivery_attempts VALUES
            (1,1,100,'worker','http',30100,0,0,NULL,200,'dead_lettered','abandoned',NULL),
            (3,1,300,'worker','amqp',30300,1,2,290,NULL,'leased',NULL,NULL);
         INSERT INTO admin_redrives VALUES (1,3,3,250);
         UPDATE sqlite_sequence SET seq=70 WHERE name='deliveries';"
    ).unwrap();
    let snapshot = |db: &Connection| {
        [
            HISTORICAL_DELIVERIES,
            "SELECT lease_owner_application,message_expires_at_unix_ms,retry_max_attempts FROM deliveries ORDER BY id",
            "SELECT * FROM delivery_attempts ORDER BY delivery_id,attempt",
            "SELECT * FROM admin_redrives",
            "SELECT seq FROM sqlite_sequence WHERE name='deliveries'",
        ].map(|sql| snapshot_rows(db, sql))
    };
    let before = snapshot(&db);
    drop(db);
    let store = SqliteMessageStore::open(&path).unwrap();
    assert_eq!(snapshot(&store.connection), before);
    crate::broker::crash_support::assert_database_integrity(
        &store.connection,
        LATEST_SCHEMA_VERSION,
    );
    for (id, invalid) in [
        (1, None),
        (1, Some("unknown")),
        (2, Some("consumer_rejected")),
    ] {
        assert!(
            store
                .connection
                .execute(
                    "UPDATE deliveries SET dead_letter_reason=?1 WHERE id=?2",
                    rusqlite::params![invalid, id]
                )
                .is_err()
        );
    }
}
