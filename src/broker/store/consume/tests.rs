use std::time::{Duration, UNIX_EPOCH};

use bytes::Bytes;
use rusqlite::Connection;
use tokio::time::timeout;

use crate::broker::{
    message::{MessageId, NewMessage},
    publish::{PublishOutcome, PublishReceipt},
};

use super::super::{
    INSERT_MESSAGE,
    actor::start_message_store,
    message_id_to_sql,
    tests::{
        INITIAL_SCHEMA, PUBLISHING_SCHEMA, RESOURCE_SCHEMA, message, message_with_key, subscription,
    },
};
use super::*;

#[derive(PartialEq, Eq)]
struct DeliveryState {
    state: String,
    attempt_count: i64,
    token: Option<Vec<u8>>,
    expires_at: Option<i64>,
    completed_at: Option<i64>,
}

fn delivery_state(connection: &Connection, id: DeliveryId) -> Option<DeliveryState> {
    connection.query_row(
        "SELECT state, attempt_count, lease_token, lease_expires_at_unix_ms, completed_at_unix_ms
         FROM deliveries WHERE id = ?1",
        [i64::try_from(id.as_u64()).unwrap()],
        |row| Ok(DeliveryState {
            state: row.get(0)?,
            attempt_count: row.get(1)?,
            token: row.get(2)?,
            expires_at: row.get(3)?,
            completed_at: row.get(4)?,
        }),
    ).optional().unwrap()
}

fn assert_available(connection: &Connection, id: DeliveryId) {
    let state = delivery_state(connection, id).unwrap();
    assert_eq!(state.state, "available");
    assert_eq!(state.attempt_count, 0);
    assert!(state.token.is_none());
    assert_eq!(state.expires_at, None);
    assert_eq!(state.completed_at, None);
}

fn assert_completed(connection: &Connection, id: DeliveryId) -> i64 {
    let state = delivery_state(connection, id).unwrap();
    assert_eq!(state.state, "completed");
    assert_eq!(state.attempt_count, 1);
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
fn store_migrates_v3_to_v4_preserving_available_deliveries() {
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
        INSERT_MESSAGE,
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
        include_str!("../scripts/insert_delivery.sql"),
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
    assert_eq!(version, 4);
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
    assert_available(&store.connection, id);
    let invalid_update = store.connection.execute(
        "UPDATE deliveries SET state = 'leased' WHERE id = ?1",
        [delivery_id],
    );
    assert!(
        matches!(invalid_update, Err(rusqlite::Error::SqliteFailure(error, _)) if error.extended_code == rusqlite::ffi::SQLITE_CONSTRAINT_CHECK)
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
    assert_available(&store.connection, future_id);
    assert_available(&store.connection, foreign_id);
    assert!(matches!(
        store.receive_with_clock(&"unknown".parse().unwrap(), &delivery_target, || time(
            100_000
        )),
        Err(StoreError::TargetNotFound)
    ));
}

#[test]
fn subscription_consumers_settle_deliveries_independently() {
    let directory = tempfile::tempdir().unwrap();
    let mut store = SqliteMessageStore::open(&directory.path().join("spool.db")).unwrap();
    let namespace: EntityName = "veyra".parse().unwrap();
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
        .complete(&namespace, audit.id(), audit.lease().token())
        .unwrap();
    assert_completed(&store.connection, audit.id());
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
            store.complete_with_clock(namespace, id, token, || time(now_ms)),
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
        store.complete_with_clock(&namespace, first_id, token, || time(129_999)),
        Err(StoreError::Complete(_))
    ));
    assert!(delivery_state(&store.connection, first_id) == previous);
    drop(store);

    let mut store = SqliteMessageStore::open(&path).unwrap();
    assert!(delivery_state(&store.connection, first_id) == previous);
    store
        .complete_with_clock(&namespace, first_id, token, || time(129_999))
        .unwrap();
    assert_eq!(assert_completed(&store.connection, first_id), 129_999);
    let completed = delivery_state(&store.connection, first_id);
    assert!(matches!(
        store.complete_with_clock(&namespace, first_id, token, || time(129_999)),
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
    assert_available(&store.connection, id);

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
                .complete(namespace.clone(), leased.id(), leased.lease().token())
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
    assert_completed(&store.connection, id);
    let stored = store.get_message(&namespace, message_id).unwrap().unwrap();
    assert!(stored.message() == &original);
}
