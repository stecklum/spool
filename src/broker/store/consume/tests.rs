use crate::broker::store::LATEST_SCHEMA_VERSION;
use std::time::{Duration, UNIX_EPOCH};

use bytes::Bytes;
use rusqlite::Connection;
use tokio::time::timeout;

use crate::broker::{
    message::{MessageId, NewMessage, PublishTarget},
    publish::{PublishOutcome, PublishReceipt},
    resource::EntityKey,
};

use super::super::{
    actor::start_message_store,
    message_id_from_sql, message_id_to_sql,
    tests::{
        CONSUMPTION_SCHEMA, INITIAL_SCHEMA, INSERT_HISTORICAL_MESSAGE, PUBLISHING_SCHEMA,
        RESOURCE_SCHEMA, message, message_with_key, subscription,
    },
};
use super::*;

mod batch;
mod history;
mod ordering;
mod ownership;
mod retry;

#[derive(PartialEq, Eq)]
struct DeliveryState {
    state: String,
    attempt_count: i64,
    token: Option<Vec<u8>>,
    expires_at: Option<i64>,
    completed_at: Option<i64>,
    available_at: i64,
}

fn delivery_state(connection: &Connection, id: DeliveryId) -> Option<DeliveryState> {
    connection.query_row(
        "SELECT state, attempt_count, lease_token, lease_expires_at_unix_ms, completed_at_unix_ms,
                available_at_unix_ms
         FROM deliveries WHERE id = ?1",
        [i64::try_from(id.as_u64()).unwrap()],
        |row| Ok(DeliveryState {
            state: row.get(0)?,
            attempt_count: row.get(1)?,
            token: row.get(2)?,
            expires_at: row.get(3)?,
            completed_at: row.get(4)?,
            available_at: row.get(5)?,
        }),
    ).optional().unwrap()
}

fn assert_available(connection: &Connection, id: DeliveryId, expected_attempt_count: i64) -> i64 {
    let state = delivery_state(connection, id).unwrap();
    assert_eq!(state.state, "available");
    assert_eq!(state.attempt_count, expected_attempt_count);
    assert!(state.token.is_none());
    assert_eq!(state.expires_at, None);
    assert_eq!(state.completed_at, None);
    state.available_at
}

fn assert_completed(connection: &Connection, id: DeliveryId, expected_attempt_count: i64) -> i64 {
    let state = delivery_state(connection, id).unwrap();
    assert_eq!(state.state, "completed");
    assert_eq!(state.attempt_count, expected_attempt_count);
    assert!(state.token.is_none());
    assert_eq!(state.expires_at, None);
    let completed_at = state.completed_at.unwrap();
    assert!(completed_at >= 0);
    completed_at
}

fn time(millis: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_millis(millis)
}

fn created(outcome: PublishOutcome) -> PublishReceipt {
    match outcome {
        PublishOutcome::Created(receipt) => receipt,
        PublishOutcome::Existing(_) => panic!("expected a new publication"),
    }
}

fn publish_queue_at(
    store: &mut SqliteMessageStore,
    namespace: &EntityName,
    target: &PublishTarget,
    payload: &'static [u8],
    available_at: i64,
) -> (DeliveryId, MessageId, NewMessage) {
    let message = message_with_key(target.clone(), Bytes::from_static(payload), None);
    let receipt = created(store.publish(namespace, message.clone()).unwrap());
    let message_id = message_id_to_sql(receipt.message_id()).unwrap();
    let delivery_id: i64 = store
        .connection
        .query_row(
            "UPDATE deliveries SET available_at_unix_ms = ?1 WHERE message_id = ?2 RETURNING id",
            params![available_at, message_id],
            |row| row.get(0),
        )
        .unwrap();
    (
        delivery_id_from_sql(delivery_id).unwrap(),
        receipt.message_id(),
        message,
    )
}

#[test]
fn store_migrates_from_v3_preserving_available_deliveries() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("spool.db");
    let namespace: EntityName = "veyra".parse().unwrap();
    let queue: EntityName = "exports".parse().unwrap();
    let expected = message(
        PublishTarget::Queue(queue.clone()),
        Bytes::from_static(b"\0\xffexport"),
    );
    let mut connection = Connection::open(&path).unwrap();
    connection
        .pragma_update(None, "foreign_keys", "ON")
        .unwrap();
    let tx = connection.transaction().unwrap();
    for schema in [INITIAL_SCHEMA, RESOURCE_SCHEMA, PUBLISHING_SCHEMA] {
        tx.execute_batch(schema).unwrap();
    }
    tx.execute(
        "INSERT INTO queues (namespace, name) VALUES (?1, ?2)",
        [namespace.as_str(), queue.as_str()],
    )
    .unwrap();
    tx.execute(
        INSERT_HISTORICAL_MESSAGE,
        params![
            namespace.as_str(),
            "queue",
            queue.as_str(),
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
    let message_id = tx.last_insert_rowid();
    tx.execute(
        "INSERT INTO deliveries (namespace, message_id, target_kind, target_name,
             subscription_name, state, attempt_count, available_at_unix_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, 'available', 0, ?6)",
        params![
            namespace.as_str(),
            message_id,
            "queue",
            queue.as_str(),
            Option::<&str>::None,
            1_234_i64,
        ],
    )
    .unwrap();
    let delivery_id = tx.last_insert_rowid();
    tx.execute(
        include_str!("../scripts/insert_publish_deduplication.sql"),
        params![
            namespace.as_str(),
            "queue",
            queue.as_str(),
            "work-check-123",
            message_id,
        ],
    )
    .unwrap();
    tx.pragma_update(None, "user_version", 3).unwrap();
    tx.commit().unwrap();
    drop(connection);

    let mut store = SqliteMessageStore::open(&path).unwrap();
    let version: i64 = store
        .connection
        .pragma_query_one(None, "user_version")
        .unwrap();
    assert_eq!(version, LATEST_SCHEMA_VERSION);
    let deduplicated_id: i64 = store
        .connection
        .query_row(
            include_str!("../scripts/find_publish_deduplication.sql"),
            params![
                namespace.as_str(),
                "queue",
                queue.as_str(),
                "work-check-123"
            ],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(deduplicated_id, message_id);
    let id = delivery_id_from_sql(delivery_id).unwrap();
    assert_available(&store.connection, id, 0);
    let invalid_update = store.connection.execute(
        "UPDATE deliveries SET state = 'leased' WHERE id = ?1",
        [delivery_id],
    );
    assert!(
        matches!(invalid_update, Err(rusqlite::Error::SqliteFailure(error, _)) if error.extended_code.get() == rusqlite::ffi::SQLITE_CONSTRAINT_CHECK)
    );

    let delivery = store
        .receive(&namespace, &DeliveryTarget::Queue(queue))
        .unwrap()
        .unwrap();
    assert_eq!(delivery.id(), id);
    assert_eq!(
        delivery.message().id(),
        message_id_from_sql(message_id).unwrap()
    );
    assert_eq!(delivery.message().accepted_at(), time(1_234));
    assert!(delivery.message().message() == &expected);
}

#[test]
fn receive_reserves_next_available_queue_delivery() {
    let directory = tempfile::tempdir().unwrap();
    let mut store = SqliteMessageStore::open(&directory.path().join("spool.db")).unwrap();
    let namespace: EntityName = "quantabudget".parse().unwrap();
    let other_namespace: EntityName = "veyra".parse().unwrap();
    let queue: EntityName = "exports".parse().unwrap();
    let target = PublishTarget::Queue(queue.clone());
    let delivery_target = DeliveryTarget::Queue(queue);
    for ns in [&namespace, &other_namespace] {
        store.create_namespace(ns).unwrap();
        store
            .create_entity(&EntityKey::new(ns.clone(), target.clone()))
            .unwrap();
    }

    let later = publish_queue_at(&mut store, &namespace, &target, b"later", 100_000);
    let first = publish_queue_at(&mut store, &namespace, &target, b"\0\xfffirst", 80_000);
    let second = publish_queue_at(&mut store, &namespace, &target, b"second", 80_000);
    let (future_id, _, _) = publish_queue_at(&mut store, &namespace, &target, b"future", 100_001);
    let (foreign_id, _, _) =
        publish_queue_at(&mut store, &other_namespace, &target, b"foreign", 70_000);
    assert!(first.0.as_u64() < second.0.as_u64());
    assert!(DeliveryId::try_from(0).is_err());
    assert!(DeliveryId::try_from(i64::MAX as u64 + 1).is_err());
    assert_eq!(
        DeliveryId::try_from(i64::MAX as u64).unwrap().as_u64(),
        i64::MAX as u64
    );

    for (expected_id, message_id, expected_content) in [first, second, later] {
        let delivery = store
            .receive_with_clock(&namespace, &delivery_target, || time(100_000))
            .unwrap()
            .unwrap();
        assert_eq!(delivery.id(), expected_id);
        assert_eq!(delivery.namespace(), &namespace);
        assert_eq!(delivery.target(), &delivery_target);
        assert_eq!(delivery.message().id(), message_id);
        assert!(delivery.message().message() == &expected_content);
        assert_eq!(delivery.attempt_count().get(), 1);
        assert_eq!(delivery.lease().expires_at(), time(130_000));
        let token = delivery.lease().token();
        assert_eq!(
            uuid::Uuid::from_bytes(*token.as_bytes()).get_version_num(),
            4
        );
        assert_eq!(format!("{token:?}"), "LeaseToken([REDACTED])");
        let state = delivery_state(&store.connection, expected_id).unwrap();
        assert_eq!(state.state, "leased");
        assert_eq!(state.attempt_count, 1);
        assert!(state.token.as_deref() == Some(token.as_bytes().as_slice()));
        assert_eq!(state.expires_at, Some(130_000));
        assert_eq!(state.completed_at, None);
    }
    assert!(
        store
            .receive_with_clock(&namespace, &delivery_target, || time(100_000))
            .unwrap()
            .is_none()
    );
    assert_available(&store.connection, future_id, 0);
    assert_available(&store.connection, foreign_id, 0);
    assert!(matches!(
        store.receive_with_clock(&"unknown".parse().unwrap(), &delivery_target, || time(
            100_000
        )),
        Err(StoreError::NamespaceNotFound)
    ));
}

#[test]
fn subscription_consumers_settle_deliveries_independently() {
    let directory = tempfile::tempdir().unwrap();
    let mut store = SqliteMessageStore::open(&directory.path().join("spool.db")).unwrap();
    let namespace: EntityName = "veyra".parse().unwrap();
    let topic: EntityName = "work".parse().unwrap();
    let target = PublishTarget::Topic(topic.clone());
    store.create_namespace(&namespace).unwrap();
    store
        .create_entity(&EntityKey::new(namespace.clone(), target.clone()))
        .unwrap();
    for name in ["audit", "notifications"] {
        store
            .create_subscription(&subscription("veyra", "work", name, &["work.*"]))
            .unwrap();
    }
    let original = message(target, Bytes::from_static(b"work"));
    let receipt = created(store.publish(&namespace, original.clone()).unwrap());
    let subscription_target = |name: &str| DeliveryTarget::Subscription {
        topic: topic.clone(),
        subscription: name.parse().unwrap(),
    };
    assert!(matches!(
        store.receive(&namespace, &subscription_target("missing")),
        Err(StoreError::TargetNotFound)
    ));
    let audit_target = subscription_target("audit");
    let audit = store.receive(&namespace, &audit_target).unwrap().unwrap();
    let notifications = store
        .receive(&namespace, &subscription_target("notifications"))
        .unwrap()
        .unwrap();
    assert_eq!(audit.message().id(), receipt.message_id());
    assert_eq!(notifications.message().id(), receipt.message_id());
    assert_ne!(audit.id(), notifications.id());
    assert_ne!(audit.lease().token(), notifications.lease().token());

    let notification_state = delivery_state(&store.connection, notifications.id()).unwrap();
    assert_eq!(notification_state.state, "leased");
    store
        .complete(
            &ConsumerAccess::Trusted,
            &LeaseSettlement::new(namespace.clone(), audit.id(), audit.lease().token()),
        )
        .unwrap();
    assert_completed(&store.connection, audit.id(), 1);
    assert!(delivery_state(&store.connection, notifications.id()) == Some(notification_state));
    assert!(store.receive(&namespace, &audit_target).unwrap().is_none());
    assert_eq!(receipt.delivery_count(), 2);
    assert_eq!(
        store.publish(&namespace, original).unwrap(),
        PublishOutcome::Existing(receipt)
    );
}

#[test]
fn complete_requires_current_unexpired_lease() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("spool.db");
    let mut store = SqliteMessageStore::open(&path).unwrap();
    let namespace: EntityName = "quantabudget".parse().unwrap();
    let foreign_namespace: EntityName = "veyra".parse().unwrap();
    let queue: EntityName = "exports".parse().unwrap();
    let target = PublishTarget::Queue(queue.clone());
    let delivery_target = DeliveryTarget::Queue(queue);
    store.create_namespace(&namespace).unwrap();
    store
        .create_entity(&EntityKey::new(namespace.clone(), target.clone()))
        .unwrap();
    let [first_id, boundary_id, expired_id, available_id] = [b"a", b"b", b"c", b"d"]
        .map(|payload| publish_queue_at(&mut store, &namespace, &target, payload, 90_000).0);
    let [first, boundary, expired] = [first_id, boundary_id, expired_id].map(|id| {
        let delivery = store
            .receive_with_clock(&namespace, &delivery_target, || time(100_000))
            .unwrap()
            .unwrap();
        assert_eq!(delivery.id(), id);
        assert_eq!(delivery.lease().expires_at(), time(130_000));
        delivery
    });

    let token = first.lease().token();
    for (namespace, id, token, now_ms) in [
        (&namespace, first_id, boundary.lease().token(), 100_001),
        (&foreign_namespace, first_id, token, 100_001),
        (
            &namespace,
            DeliveryId::try_from(i64::MAX as u64).unwrap(),
            token,
            100_001,
        ),
        (&namespace, available_id, token, 100_001),
        (&namespace, boundary_id, boundary.lease().token(), 130_000),
        (&namespace, expired_id, expired.lease().token(), 130_001),
    ] {
        let previous = delivery_state(&store.connection, id);
        assert!(matches!(
            store.complete_with_clock(
                &ConsumerAccess::Trusted,
                &LeaseSettlement::new(namespace.clone(), id, token),
                || time(now_ms)
            ),
            Err(StoreError::LeaseLost)
        ));
        assert!(delivery_state(&store.connection, id) == previous);
    }

    let previous = delivery_state(&store.connection, first_id);
    store
        .connection
        .execute_batch(
            "CREATE TEMP TRIGGER fail_complete BEFORE UPDATE OF state ON main.deliveries
         WHEN NEW.state = 'completed'
         BEGIN SELECT RAISE(ABORT, 'simulated complete failure'); END;",
        )
        .unwrap();
    assert!(matches!(
        store.complete_with_clock(
            &ConsumerAccess::Trusted,
            &LeaseSettlement::new(namespace.clone(), first_id, token),
            || time(129_999)
        ),
        Err(StoreError::Complete(_))
    ));
    assert!(delivery_state(&store.connection, first_id) == previous);
    drop(store);

    let mut store = SqliteMessageStore::open(&path).unwrap();
    assert!(delivery_state(&store.connection, first_id) == previous);
    store
        .complete_with_clock(
            &ConsumerAccess::Trusted,
            &LeaseSettlement::new(namespace.clone(), first_id, token),
            || time(129_999),
        )
        .unwrap();
    assert_eq!(assert_completed(&store.connection, first_id, 1), 129_999);
    let completed = delivery_state(&store.connection, first_id);
    assert!(matches!(
        store.complete_with_clock(
            &ConsumerAccess::Trusted,
            &LeaseSettlement::new(namespace.clone(), first_id, token),
            || time(129_999)
        ),
        Err(StoreError::LeaseLost)
    ));
    assert!(delivery_state(&store.connection, first_id) == completed);
}

#[test]
fn receive_rolls_back_when_message_reconstruction_fails() {
    let directory = tempfile::tempdir().unwrap();
    let mut store = SqliteMessageStore::open(&directory.path().join("spool.db")).unwrap();
    let namespace: EntityName = "quantabudget".parse().unwrap();
    let queue: EntityName = "exports".parse().unwrap();
    let target = PublishTarget::Queue(queue.clone());
    let delivery_target = DeliveryTarget::Queue(queue);
    store.create_namespace(&namespace).unwrap();
    store
        .create_entity(&EntityKey::new(namespace.clone(), target.clone()))
        .unwrap();
    let (id, message_id, original) =
        publish_queue_at(&mut store, &namespace, &target, b"export", 90_000);
    let sql_id = message_id_to_sql(message_id).unwrap();
    let update_subject = "UPDATE messages SET subject = ?1 WHERE id = ?2";

    store
        .connection
        .execute(update_subject, params!["work..invalid", sql_id])
        .unwrap();
    assert!(matches!(
        store.receive(&namespace, &delivery_target),
        Err(StoreError::InvalidStoredData {
            field: "subject",
            ..
        })
    ));
    assert_available(&store.connection, id, 0);

    store
        .connection
        .execute(update_subject, params![original.subject().as_str(), sql_id])
        .unwrap();
    let delivery = store
        .receive(&namespace, &delivery_target)
        .unwrap()
        .unwrap();
    assert_eq!(delivery.id(), id);
    assert_eq!(delivery.attempt_count().get(), 1);
    assert!(delivery.message().message() == &original);
}

#[test]
fn message_store_actor_prevents_duplicate_delivery_reservations() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("spool.db");
    let namespace: EntityName = "quantabudget".parse().unwrap();
    let queue: EntityName = "exports".parse().unwrap();
    let target = PublishTarget::Queue(queue.clone());
    let delivery_target = DeliveryTarget::Queue(queue);
    let original = message_with_key(target.clone(), Bytes::from_static(b"\0\xffexport"), None);
    let deadline = Duration::from_secs(10);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let (id, message_id, shutdown) = runtime.block_on(async {
        let (handle, worker) = timeout(deadline, start_message_store(path.clone()))
            .await
            .expect("storage startup timed out")
            .unwrap();
        let (id, message_id) = timeout(deadline, async {
            handle.create_namespace(namespace.clone()).await.unwrap();
            handle
                .create_entity(EntityKey::new(namespace.clone(), target))
                .await
                .unwrap();
            let receipt = created(
                handle
                    .publish(namespace.clone(), original.clone())
                    .await
                    .unwrap(),
            );
            let receive_task = || {
                let handle = handle.clone();
                let namespace = namespace.clone();
                let target = delivery_target.clone();
                tokio::spawn(async move { handle.receive(namespace, target).await })
            };
            let (first, second) = tokio::join!(receive_task(), receive_task());
            let leased = match (first.unwrap().unwrap(), second.unwrap().unwrap()) {
                (Some(leased), None) | (None, Some(leased)) => leased,
                _ => panic!("exactly one consumer must reserve the delivery"),
            };
            assert_eq!(leased.message().id(), receipt.message_id());
            assert!(leased.message().message() == &original);
            handle
                .complete(
                    ConsumerAccess::Trusted,
                    LeaseSettlement::new(namespace.clone(), leased.id(), leased.lease().token()),
                )
                .await
                .unwrap();
            (leased.id(), receipt.message_id())
        })
        .await
        .expect("consumer operations timed out");
        drop(handle);
        (id, message_id, timeout(deadline, worker.join()).await)
    });
    runtime.shutdown_timeout(Duration::from_secs(1));
    shutdown.expect("storage shutdown timed out").unwrap();

    let store = SqliteMessageStore::open(&path).unwrap();
    let count: i64 = store
        .connection
        .query_row("SELECT COUNT(*) FROM deliveries", [], |row| row.get(0))
        .unwrap();
    assert_eq!(count, 1);
    assert_completed(&store.connection, id, 1);
    let stored = store.get_message(&namespace, message_id).unwrap().unwrap();
    assert!(stored.message() == &original);
}

fn create_queue(
    store: &mut SqliteMessageStore,
    namespace: &EntityName,
    name: &str,
) -> (PublishTarget, DeliveryTarget) {
    let name: EntityName = name.parse().unwrap();
    let target = PublishTarget::Queue(name.clone());
    store
        .create_entity(&EntityKey::new(namespace.clone(), target.clone()))
        .unwrap();
    (target, DeliveryTarget::Queue(name))
}

#[test]
fn store_migrates_from_v4_preserving_delivery_states() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("spool.db");
    let namespace: EntityName = "veyra".parse().unwrap();
    let queue: EntityName = "exports".parse().unwrap();
    let now = system_time_to_unix_ms(SystemTime::now()).unwrap();
    let available_at = now - 60_000;
    let mut connection = Connection::open(&path).unwrap();
    connection
        .pragma_update(None, "foreign_keys", "ON")
        .unwrap();
    let tx = connection.transaction().unwrap();
    for schema in [
        INITIAL_SCHEMA,
        RESOURCE_SCHEMA,
        PUBLISHING_SCHEMA,
        CONSUMPTION_SCHEMA,
    ] {
        tx.execute_batch(schema).unwrap();
    }
    tx.execute(
        "INSERT INTO queues (namespace, name) VALUES (?1, ?2)",
        [namespace.as_str(), queue.as_str()],
    )
    .unwrap();

    let mut fixtures = Vec::new();
    for (payload, state, attempt_count, expires_at, completed_at) in [
        (&b"available"[..], "available", 0, None, None),
        (&b"active"[..], "leased", 1, Some(now + 30_000), None),
        (&b"expired"[..], "leased", 2, Some(now - 1), None),
        (&b"completed"[..], "completed", 1, None, Some(now - 1)),
    ] {
        let expected = message(
            PublishTarget::Queue(queue.clone()),
            Bytes::from_static(payload),
        );
        tx.execute(
            INSERT_HISTORICAL_MESSAGE,
            params![
                namespace.as_str(),
                "queue",
                queue.as_str(),
                "work.check_requested",
                "application/octet-stream",
                expected.payload().as_ref(),
                r#"[["source","veyra-api"]]"#,
                "request-42",
                "work-check-123",
                available_at,
            ],
        )
        .unwrap();
        let message_id = tx.last_insert_rowid();
        let token = expires_at.map(|_| LeaseToken::generate());
        tx.execute(
            "INSERT INTO deliveries (namespace, message_id, target_kind, target_name, state,
                    attempt_count, available_at_unix_ms, lease_token, lease_expires_at_unix_ms, completed_at_unix_ms)
             VALUES (?1, ?2, 'queue', ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
            params![namespace.as_str(), message_id, queue.as_str(), state, attempt_count, available_at,
                token.as_ref().map(|token| token.as_bytes().as_slice()), expires_at, completed_at],
        ).unwrap();
        let id = delivery_id_from_sql(tx.last_insert_rowid()).unwrap();
        fixtures.push((
            id,
            message_id_from_sql(message_id).unwrap(),
            expected,
            delivery_state(&tx, id).unwrap(),
        ));
    }
    tx.pragma_update(None, "user_version", 4).unwrap();
    tx.commit().unwrap();
    drop(connection);

    let store = SqliteMessageStore::open(&path).unwrap();
    let version: i64 = store
        .connection
        .pragma_query_one(None, "user_version")
        .unwrap();
    assert_eq!(version, LATEST_SCHEMA_VERSION);
    for name in [
        "deliveries_expired_queue",
        "deliveries_expired_subscription",
    ] {
        let exists: bool = store
            .connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type = 'index' AND name = ?1)",
                [name],
                |row| row.get(0),
            )
            .unwrap();
        assert!(exists, "missing index {name}");
    }
    for (id, message_id, expected, previous) in fixtures {
        assert!(delivery_state(&store.connection, id) == Some(previous));
        let stored = store.get_message(&namespace, message_id).unwrap().unwrap();
        assert!(stored.message() == &expected);
        assert_eq!(
            system_time_to_unix_ms(stored.accepted_at()).unwrap(),
            available_at
        );
    }
}

#[test]
fn renew_extends_only_the_current_unexpired_lease() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("spool.db");
    let mut store = SqliteMessageStore::open(&path).unwrap();
    let namespace: EntityName = "veyra".parse().unwrap();
    let foreign: EntityName = "quantabudget".parse().unwrap();
    store.create_namespace(&namespace).unwrap();
    let (target, delivery_target) = create_queue(&mut store, &namespace, "exports");
    let (id, _, _) = publish_queue_at(&mut store, &namespace, &target, b"work", 90_000);
    let (available_id, _, _) =
        publish_queue_at(&mut store, &namespace, &target, b"available", 90_000);
    let delivery = store
        .receive_with_clock(&namespace, &delivery_target, || time(100_000))
        .unwrap()
        .unwrap();
    assert_eq!(delivery.id(), id);
    assert_eq!(delivery.lease().expires_at(), time(130_000));
    let token = delivery.lease().token();
    let mut expected = delivery_state(&store.connection, id).unwrap();
    assert_eq!(expected.attempt_count, 1);
    expected.expires_at = Some(150_000);

    for now in [120_000, 120_000, 110_000] {
        let (renewed, _) = store
            .renew_with_clock(
                &ConsumerAccess::Trusted,
                &LeaseSettlement::new(namespace.clone(), id, token),
                || time(now),
            )
            .unwrap();
        assert_eq!(renewed.expires_at(), time(150_000));
        assert_eq!(renewed.token(), token);
        assert!(delivery_state(&store.connection, id).as_ref() == Some(&expected));
    }

    for (ns, id, token, now) in [
        (&namespace, id, LeaseToken::generate(), 120_001),
        (&foreign, id, token, 120_001),
        (
            &namespace,
            DeliveryId::try_from(i64::MAX as u64).unwrap(),
            token,
            120_001,
        ),
        (&namespace, available_id, token, 120_001),
        (&namespace, id, token, 150_000),
        (&namespace, id, token, 150_001),
    ] {
        let previous = delivery_state(&store.connection, id);
        assert!(matches!(
            store.renew_with_clock(
                &ConsumerAccess::Trusted,
                &LeaseSettlement::new(ns.clone(), id, token),
                || time(now)
            ),
            Err(StoreError::LeaseLost)
        ));
        assert!(delivery_state(&store.connection, id) == previous);
    }
    drop(store);

    let mut store = SqliteMessageStore::open(&path).unwrap();
    assert!(delivery_state(&store.connection, id) == Some(expected));
    store
        .complete_with_clock(
            &ConsumerAccess::Trusted,
            &LeaseSettlement::new(namespace.clone(), id, token),
            || time(140_000),
        )
        .unwrap();
    assert_eq!(assert_completed(&store.connection, id, 1), 140_000);
}

#[test]
fn abandon_releases_delivery_and_fences_previous_lease() {
    let directory = tempfile::tempdir().unwrap();
    let mut store = SqliteMessageStore::open(&directory.path().join("spool.db")).unwrap();
    let namespace: EntityName = "veyra".parse().unwrap();
    let foreign: EntityName = "quantabudget".parse().unwrap();
    store.create_namespace(&namespace).unwrap();
    let (target, delivery_target) = create_queue(&mut store, &namespace, "exports");
    let (id, message_id, _) = publish_queue_at(&mut store, &namespace, &target, b"work", 90_000);
    let first = store
        .receive_with_clock(&namespace, &delivery_target, || time(100_000))
        .unwrap()
        .unwrap();
    let old_token = first.lease().token();

    store
        .abandon_with_clock(
            &ConsumerAccess::Trusted,
            &LeaseSettlement::new(namespace.clone(), id, old_token),
            || time(110_000),
        )
        .unwrap();
    assert_eq!(assert_available(&store.connection, id, 1), 111_000);
    assert!(
        store
            .receive_with_clock(&namespace, &delivery_target, || time(110_000))
            .unwrap()
            .is_none()
    );

    let second = store
        .receive_with_clock(&namespace, &delivery_target, || time(111_000))
        .unwrap()
        .unwrap();
    let token = second.lease().token();
    assert_eq!(second.id(), id);
    assert_eq!(second.message().id(), message_id);
    assert_eq!(second.attempt_count().get(), 2);
    assert_ne!(old_token, token);
    let current = delivery_state(&store.connection, id);
    let now = || time(111_001);
    assert!(matches!(
        store.complete_with_clock(
            &ConsumerAccess::Trusted,
            &LeaseSettlement::new(namespace.clone(), id, old_token),
            now
        ),
        Err(StoreError::LeaseLost)
    ));
    assert!(matches!(
        store.renew_with_clock(
            &ConsumerAccess::Trusted,
            &LeaseSettlement::new(namespace.clone(), id, old_token),
            now
        ),
        Err(StoreError::LeaseLost)
    ));
    assert!(matches!(
        store.abandon_with_clock(
            &ConsumerAccess::Trusted,
            &LeaseSettlement::new(namespace.clone(), id, old_token),
            now
        ),
        Err(StoreError::LeaseLost)
    ));
    assert!(delivery_state(&store.connection, id) == current);
    store
        .complete_with_clock(
            &ConsumerAccess::Trusted,
            &LeaseSettlement::new(namespace.clone(), id, token),
            now,
        )
        .unwrap();
    assert_eq!(assert_completed(&store.connection, id, 2), 111_001);

    for (attempt_namespace, attempt_time) in [(&foreign, 200_001), (&namespace, 230_000)] {
        let (id, _, _) = publish_queue_at(&mut store, &namespace, &target, b"other", 190_000);
        let delivery = store
            .receive_with_clock(&namespace, &delivery_target, || time(200_000))
            .unwrap()
            .unwrap();
        assert_eq!(delivery.id(), id);
        let previous = delivery_state(&store.connection, id);
        assert!(matches!(
            store.abandon_with_clock(
                &ConsumerAccess::Trusted,
                &LeaseSettlement::new(attempt_namespace.clone(), id, delivery.lease().token()),
                || time(attempt_time)
            ),
            Err(StoreError::LeaseLost)
        ));
        assert!(delivery_state(&store.connection, id) == previous);
    }
}

fn receive_at(
    store: &mut SqliteMessageStore,
    namespace: &EntityName,
    target: &DeliveryTarget,
    now: u64,
) -> LeasedDelivery {
    store
        .receive_with_clock(namespace, target, || time(now))
        .unwrap()
        .expect("expected a delivery")
}

#[test]
fn receive_recovers_expired_leases_in_target_scope() {
    let directory = tempfile::tempdir().unwrap();
    let mut store = SqliteMessageStore::open(&directory.path().join("spool.db")).unwrap();
    let namespace: EntityName = "veyra".parse().unwrap();
    let foreign: EntityName = "quantabudget".parse().unwrap();
    store.create_namespace(&namespace).unwrap();
    let (target, delivery_target) = create_queue(&mut store, &namespace, "exports");
    let (other_target, other_delivery_target) = create_queue(&mut store, &namespace, "other");
    store.create_namespace(&foreign).unwrap();
    let (foreign_target, foreign_delivery_target) = create_queue(&mut store, &foreign, "exports");

    let (id, message_id, _) =
        publish_queue_at(&mut store, &namespace, &target, b"original", 90_000);
    let first = receive_at(&mut store, &namespace, &delivery_target, 100_000);
    assert_eq!(first.id(), id);
    assert_eq!(first.attempt_count().get(), 1);
    assert_eq!(first.lease().expires_at(), time(130_000));
    let original = delivery_state(&store.connection, id);

    publish_queue_at(&mut store, &namespace, &other_target, b"other", 90_000);
    let other = receive_at(&mut store, &namespace, &other_delivery_target, 100_000);
    publish_queue_at(&mut store, &foreign, &foreign_target, b"foreign", 90_000);
    let foreign_lease = receive_at(&mut store, &foreign, &foreign_delivery_target, 100_000);
    publish_queue_at(&mut store, &namespace, &target, b"still valid", 90_000);
    let active = receive_at(&mut store, &namespace, &delivery_target, 120_000);
    assert_eq!(active.lease().expires_at(), time(150_000));
    let isolated_ids = [other.id(), foreign_lease.id(), active.id()];
    let previous = isolated_ids.map(|id| delivery_state(&store.connection, id).unwrap());

    assert!(
        store
            .receive_with_clock(&namespace, &delivery_target, || time(129_999))
            .unwrap()
            .is_none()
    );
    assert!(delivery_state(&store.connection, id) == original);
    assert!(
        store
            .receive_with_clock(&namespace, &delivery_target, || time(130_000))
            .unwrap()
            .is_none()
    );
    let second = receive_at(&mut store, &namespace, &delivery_target, 131_000);
    assert_eq!(second.id(), id);
    assert_eq!(second.message().id(), message_id);
    assert_ne!(first.lease().token(), second.lease().token());
    assert_eq!(second.attempt_count().get(), 2);
    assert_eq!(second.lease().expires_at(), time(161_000));
    let recovered = delivery_state(&store.connection, id).unwrap();
    assert_eq!(recovered.state, "leased");
    assert_eq!(recovered.available_at, 131_000);
    assert!(isolated_ids.map(|id| delivery_state(&store.connection, id).unwrap()) == previous);

    let (ordered_target, ordered_delivery_target) = create_queue(&mut store, &namespace, "ordered");
    let (expired_id, _, _) = publish_queue_at(
        &mut store,
        &namespace,
        &ordered_target,
        b"expires at 130000",
        90_000,
    );
    assert_eq!(
        receive_at(&mut store, &namespace, &ordered_delivery_target, 100_000).id(),
        expired_id
    );
    let (earlier_id, _, _) =
        publish_queue_at(&mut store, &namespace, &ordered_target, b"earlier", 125_000);
    let (later_id, _, _) =
        publish_queue_at(&mut store, &namespace, &ordered_target, b"later", 135_000);
    assert_eq!(
        receive_at(&mut store, &namespace, &ordered_delivery_target, 140_000).id(),
        earlier_id
    );
    assert_eq!(assert_available(&store.connection, expired_id, 1), 131_000);
    assert_eq!(
        receive_at(&mut store, &namespace, &ordered_delivery_target, 140_000).id(),
        expired_id
    );
    assert_eq!(
        receive_at(&mut store, &namespace, &ordered_delivery_target, 140_000).id(),
        later_id
    );

    let topic: EntityName = "work".parse().unwrap();
    let target = PublishTarget::Topic(topic.clone());
    store
        .create_entity(&EntityKey::new(namespace.clone(), target.clone()))
        .unwrap();
    for name in ["audit", "notifications"] {
        store
            .create_subscription(&subscription("veyra", "work", name, &["work.*"]))
            .unwrap();
    }
    let receipt = created(
        store
            .publish(&namespace, message(target, Bytes::from_static(b"topic")))
            .unwrap(),
    );
    store
        .connection
        .execute(
            "UPDATE deliveries SET available_at_unix_ms = 90000 WHERE message_id = ?1",
            [message_id_to_sql(receipt.message_id()).unwrap()],
        )
        .unwrap();
    let audit_target = DeliveryTarget::Subscription {
        topic: topic.clone(),
        subscription: "audit".parse().unwrap(),
    };
    let notifications_target = DeliveryTarget::Subscription {
        topic,
        subscription: "notifications".parse().unwrap(),
    };
    let audit = receive_at(&mut store, &namespace, &audit_target, 100_000);
    let notifications = receive_at(&mut store, &namespace, &notifications_target, 100_000);
    let notifications_state = delivery_state(&store.connection, notifications.id());
    let renewed = receive_at(&mut store, &namespace, &audit_target, 131_000);
    assert_eq!(renewed.id(), audit.id());
    assert_eq!(renewed.message().id(), receipt.message_id());
    assert_eq!(renewed.attempt_count().get(), 2);
    assert_ne!(renewed.lease().token(), audit.lease().token());
    assert_eq!(renewed.lease().expires_at(), time(161_000));
    assert!(delivery_state(&store.connection, notifications.id()) == notifications_state);
}

#[test]
fn receive_rolls_back_recovery_when_reservation_fails() {
    let directory = tempfile::tempdir().unwrap();
    let mut store = SqliteMessageStore::open(&directory.path().join("spool.db")).unwrap();
    let namespace: EntityName = "veyra".parse().unwrap();
    store.create_namespace(&namespace).unwrap();
    let (target, delivery_target) = create_queue(&mut store, &namespace, "exports");
    let (id, message_id, original) =
        publish_queue_at(&mut store, &namespace, &target, b"work", 90_000);
    let first = receive_at(&mut store, &namespace, &delivery_target, 100_000);
    assert_eq!(first.id(), id);
    let previous = delivery_state(&store.connection, id).unwrap();
    assert_eq!(previous.state, "leased");
    assert_eq!(previous.attempt_count, 1);
    assert_eq!(previous.expires_at, Some(130_000));
    let sql_id = message_id_to_sql(message_id).unwrap();
    let update_subject = "UPDATE messages SET subject = ?1 WHERE id = ?2";

    store
        .connection
        .execute(update_subject, params!["work..invalid", sql_id])
        .unwrap();
    assert!(matches!(
        store.receive_with_clock(&namespace, &delivery_target, || time(131_000)),
        Err(StoreError::InvalidStoredData {
            field: "subject",
            ..
        })
    ));
    assert!(delivery_state(&store.connection, id) == Some(previous));

    store
        .connection
        .execute(update_subject, params![original.subject().as_str(), sql_id])
        .unwrap();
    let recovery = receive_at(&mut store, &namespace, &delivery_target, 131_000);
    assert_eq!(recovery.id(), id);
    assert_eq!(recovery.message().id(), message_id);
    assert!(recovery.message().message() == &original);
    assert_eq!(recovery.attempt_count().get(), 2);
    assert_ne!(recovery.lease().token(), first.lease().token());
}

#[test]
fn concurrent_settlement_preserves_valid_lease_transitions() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("spool.db");
    let namespace: EntityName = "veyra".parse().unwrap();
    let deadline = Duration::from_secs(10);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let ((states, renew_id), shutdown) = runtime.block_on(async {
        let (handle, worker) = timeout(deadline, start_message_store(path.clone()))
            .await
            .expect("storage startup timed out")
            .unwrap();
        let outcomes = timeout(deadline, async {
            handle.create_namespace(namespace.clone()).await.unwrap();
            let reserve = async |queue: &str| {
                let name: EntityName = queue.parse().unwrap();
                let target = PublishTarget::Queue(name.clone());
                handle
                    .create_entity(EntityKey::new(namespace.clone(), target.clone()))
                    .await
                    .unwrap();
                handle
                    .publish(
                        namespace.clone(),
                        message_with_key(target, Bytes::from_static(b"work"), None),
                    )
                    .await
                    .unwrap();
                handle
                    .receive(namespace.clone(), DeliveryTarget::Queue(name))
                    .await
                    .unwrap()
                    .unwrap()
            };

            let first = reserve("abandon-race").await;
            let abandon_id = first.id();
            let token = first.lease().token();
            let abandon_handle = handle.clone();
            let abandon_namespace = namespace.clone();
            let abandon = tokio::spawn(async move {
                abandon_handle
                    .abandon(
                        ConsumerAccess::Trusted,
                        LeaseSettlement::new(abandon_namespace, abandon_id, token),
                    )
                    .await
            });
            let complete_handle = handle.clone();
            let complete_namespace = namespace.clone();
            let complete = tokio::spawn(async move {
                complete_handle
                    .complete(
                        ConsumerAccess::Trusted,
                        LeaseSettlement::new(complete_namespace, abandon_id, token),
                    )
                    .await
            });
            let (abandon, complete) = tokio::join!(abandon, complete);
            let expected = match (abandon.unwrap(), complete.unwrap()) {
                (Ok(()), Err(StoreError::LeaseLost)) => "available",
                (Err(StoreError::LeaseLost), Ok(())) => "completed",
                results => {
                    panic!("expected exactly one successful settlement, got {results:?}")
                }
            };

            let second = reserve("renew-race").await;
            let renew_id = second.id();
            let token = second.lease().token();
            let renew_handle = handle.clone();
            let renew_namespace = namespace.clone();
            let renew = tokio::spawn(async move {
                renew_handle
                    .renew(
                        ConsumerAccess::Trusted,
                        LeaseSettlement::new(renew_namespace, renew_id, token),
                    )
                    .await
            });
            let complete_handle = handle.clone();
            let complete_namespace = namespace.clone();
            let complete = tokio::spawn(async move {
                complete_handle
                    .complete(
                        ConsumerAccess::Trusted,
                        LeaseSettlement::new(complete_namespace, renew_id, token),
                    )
                    .await
            });
            let (renew, complete) = tokio::join!(renew, complete);
            complete.unwrap().unwrap();
            match renew.unwrap() {
                Ok(lease) => {
                    assert_eq!(lease.token(), token);
                    assert!(lease.expires_at() >= second.lease().expires_at());
                }
                Err(StoreError::LeaseLost) => {}
                Err(error) => panic!("unexpected renew failure: {error}"),
            }
            let third = reserve("reject-race").await;
            let settlement =
                || LeaseSettlement::new(namespace.clone(), third.id(), third.lease().token());
            let (reject, complete) = tokio::join!(
                handle.dead_letter(ConsumerAccess::Trusted, settlement()),
                handle.complete(ConsumerAccess::Trusted, settlement()),
            );
            let reject_state = match (reject, complete) {
                (Ok(()), Err(StoreError::LeaseLost)) => "dead_lettered",
                (Err(StoreError::LeaseLost), Ok(())) => "completed",
                results => {
                    panic!("expected exactly one successful settlement, got {results:?}")
                }
            };
            (
                [(abandon_id, expected), (third.id(), reject_state)],
                renew_id,
            )
        })
        .await
        .expect("settlement commands timed out");
        drop(handle);
        (outcomes, timeout(deadline, worker.join()).await)
    });
    runtime.shutdown_timeout(Duration::from_secs(1));
    shutdown.expect("storage shutdown timed out").unwrap();

    let store = SqliteMessageStore::open(&path).unwrap();
    for (id, expected) in states {
        let delivery = delivery_state(&store.connection, id).unwrap();
        assert_eq!(delivery.state, expected);
        assert_eq!(delivery.attempt_count, 1);
        assert!(delivery.token.is_none());
        assert_eq!(delivery.expires_at, None);
        assert_eq!(delivery.completed_at.is_some(), expected == "completed");
    }
    assert_completed(&store.connection, renew_id, 1);
}

#[test]
fn renew_rolls_back_when_sqlite_update_fails() {
    let directory = tempfile::tempdir().unwrap();
    let mut store = SqliteMessageStore::open(&directory.path().join("spool.db")).unwrap();
    let namespace = "veyra".parse().unwrap();
    store.create_namespace(&namespace).unwrap();
    let (target, delivery_target) = create_queue(&mut store, &namespace, "exports");
    let (id, _, _) = publish_queue_at(&mut store, &namespace, &target, b"work", 90_000);
    let lease = receive_at(&mut store, &namespace, &delivery_target, 100_000).lease();
    let previous = delivery_state(&store.connection, id).unwrap();

    // FAIL in an AFTER trigger leaves the write for the transaction to roll back.
    store.connection.execute_batch(
        "CREATE TEMP TRIGGER fail_renew AFTER UPDATE OF lease_expires_at_unix_ms ON main.deliveries
         WHEN OLD.state = 'leased' AND NEW.state = 'leased'
              AND NEW.lease_expires_at_unix_ms > OLD.lease_expires_at_unix_ms
         BEGIN SELECT RAISE(FAIL, 'simulated renew failure'); END;",
    ).unwrap();
    let error = store
        .renew_with_clock(
            &ConsumerAccess::Trusted,
            &LeaseSettlement::new(namespace.clone(), id, lease.token()),
            || time(120_000),
        )
        .unwrap_err();
    assert!(matches!(&error, StoreError::Renew(_)), "{error}");
    assert!(
        error.to_string().contains("simulated renew failure"),
        "{error}"
    );
    assert!(delivery_state(&store.connection, id) == Some(previous));
}

#[test]
fn abandon_rolls_back_when_sqlite_update_fails() {
    let directory = tempfile::tempdir().unwrap();
    let mut store = SqliteMessageStore::open(&directory.path().join("spool.db")).unwrap();
    let namespace = "veyra".parse().unwrap();
    store.create_namespace(&namespace).unwrap();
    let (target, delivery_target) = create_queue(&mut store, &namespace, "exports");
    let (id, _, _) = publish_queue_at(&mut store, &namespace, &target, b"work", 90_000);
    let lease = receive_at(&mut store, &namespace, &delivery_target, 100_000).lease();
    let previous = delivery_state(&store.connection, id).unwrap();

    store
        .connection
        .execute_batch(
            "CREATE TEMP TRIGGER fail_abandon AFTER UPDATE OF state ON main.deliveries
         WHEN OLD.state = 'leased' AND NEW.state = 'available'
         BEGIN SELECT RAISE(FAIL, 'simulated abandon failure'); END;",
        )
        .unwrap();
    let error = store
        .abandon_with_clock(
            &ConsumerAccess::Trusted,
            &LeaseSettlement::new(namespace.clone(), id, lease.token()),
            || time(120_000),
        )
        .unwrap_err();
    assert!(matches!(&error, StoreError::Abandon(_)), "{error}");
    assert!(
        error.to_string().contains("simulated abandon failure"),
        "{error}"
    );
    assert!(delivery_state(&store.connection, id) == Some(previous));
}

#[test]
fn complete_batch_returns_individual_lease_outcomes() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = SqliteMessageStore::open(&dir.path().join("spool.db")).unwrap();
    let ns: EntityName = "demo".parse().unwrap();
    store.create_namespace(&ns).unwrap();
    let target = PublishTarget::Queue("jobs".parse().unwrap());
    store
        .create_entity(&EntityKey::new(ns.clone(), target.clone()))
        .unwrap();
    for _ in 0..4 {
        publish_queue_at(&mut store, &ns, &target, b"job", 90_000);
    }
    let queue = DeliveryTarget::Queue("jobs".parse().unwrap());
    let access = ConsumerAccess::Trusted;
    let batch = store
        .receive_batch_with_clock(&access, &ns, &queue, 4, || time(100_000))
        .unwrap();
    let delivery = &batch.deliveries;
    let at = || time(101_000);
    store
        .connection
        .execute(
            "UPDATE deliveries SET lease_expires_at_unix_ms=101000 WHERE id=?1",
            [delivery_id_to_sql(delivery[2].id()).unwrap()],
        )
        .unwrap();
    let settlement = |index: usize| {
        LeaseSettlement::new(
            ns.clone(),
            delivery[index].id(),
            delivery[index].lease().token(),
        )
    };
    let wrong_token = LeaseSettlement::new(ns.clone(), delivery[1].id(), LeaseToken::generate());
    let missing = LeaseSettlement::new(
        ns.clone(),
        DeliveryId::try_from(999_u64).unwrap(),
        LeaseToken::generate(),
    );
    for invalid in [
        vec![],
        vec![settlement(0), settlement(0)],
        (0..101).map(|_| settlement(0)).collect(),
        vec![LeaseSettlement::new(
            "other".parse().unwrap(),
            delivery[0].id(),
            delivery[0].lease().token(),
        )],
    ] {
        assert!(matches!(
            store.complete_batch_with_clock(&access, &ns, &invalid, || panic!(
                "invalid batch entered transaction"
            )),
            Err(StoreError::InvalidCompleteBatch)
        ));
    }
    let requests = [
        settlement(3),
        wrong_token,
        settlement(2),
        missing,
        settlement(0),
    ];
    let batch = store
        .complete_batch_with_clock(&access, &ns, &requests, at)
        .unwrap();
    assert!(batch.promoted_targets.is_empty());
    let results = batch.results;
    assert_eq!(
        results
            .iter()
            .map(|item| item.delivery_id)
            .collect::<Vec<_>>(),
        requests
            .iter()
            .map(|item| item.delivery_id)
            .collect::<Vec<_>>()
    );
    assert_eq!(
        results.iter().map(|item| item.status).collect::<Vec<_>>(),
        [
            CompleteStatus::Completed,
            CompleteStatus::LeaseLost,
            CompleteStatus::LeaseLost,
            CompleteStatus::LeaseLost,
            CompleteStatus::Completed
        ]
    );
    for index in [0, 3] {
        assert_eq!(
            assert_completed(&store.connection, delivery[index].id(), 1),
            101_000
        );
    }
    for index in [1, 2] {
        assert_eq!(
            delivery_state(&store.connection, delivery[index].id())
                .unwrap()
                .state,
            "leased"
        );
    }
}

#[test]
fn complete_batch_rolls_back_on_storage_failure() {
    use crate::broker::security::{
        ApiKey, ApiKeyIdentity, Principal, authorization::AuthorizationPolicy,
    };

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("spool.db");
    let mut store = SqliteMessageStore::open(&path).unwrap();
    let ns: EntityName = "demo".parse().unwrap();
    store.create_namespace(&ns).unwrap();
    let target = PublishTarget::Queue("jobs".parse().unwrap());
    store
        .create_entity(&EntityKey::new(ns.clone(), target.clone()))
        .unwrap();
    for _ in 0..3 {
        publish_queue_at(&mut store, &ns, &target, b"job", 90_000);
    }
    let queue = DeliveryTarget::Queue("jobs".parse().unwrap());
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
        namespace: ns.clone(),
        application: "worker".parse().unwrap(),
        key_id: ApiKey::generate().unwrap().id(),
        expires_at: None,
    });
    let access = policy.consumer_access(&principal, &ns).unwrap();
    let batch = store
        .receive_batch_with_clock(&access, &ns, &queue, 3, || time(100_000))
        .unwrap();
    let requests = batch
        .deliveries
        .iter()
        .map(|entry| LeaseSettlement::new(ns.clone(), entry.id(), entry.lease().token()))
        .collect::<Vec<_>>();
    let snapshot = |connection: &Connection| {
        connection.prepare(
            "SELECT state, lease_token, lease_expires_at_unix_ms, lease_owner_application FROM deliveries ORDER BY id",
        ).unwrap().query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?,
            row.get::<_, i64>(2)?, row.get::<_, String>(3)?))).unwrap()
            .collect::<rusqlite::Result<Vec<_>>>().unwrap()
    };
    let before = snapshot(&store.connection);
    store
        .connection
        .execute_batch(&format!(
            "CREATE TEMP TRIGGER fail_complete BEFORE UPDATE OF state ON deliveries
        WHEN NEW.state='completed' AND OLD.id={} BEGIN SELECT RAISE(ABORT, 'test failure'); END;",
            requests[2].delivery_id.as_u64(),
        ))
        .unwrap();
    assert!(matches!(
        store.complete_batch_with_clock(&access, &ns, &requests, || time(101_000)),
        Err(StoreError::Complete(_))
    ));
    drop(store);
    let store = SqliteMessageStore::open(&path).unwrap();
    assert_eq!(snapshot(&store.connection), before);
}
