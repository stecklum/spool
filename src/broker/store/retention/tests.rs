use std::time::UNIX_EPOCH;

use bytes::Bytes;

use crate::broker::{message::PublishTarget, resource::EntityKey};

use super::super::tests::{broker_data_snapshot, message_with_key, subscription};
use super::*;

const CUTOFF: i64 = 100_000;
const NOW: u64 = CUTOFF as u64 + 7 * 24 * 60 * 60 * 1000;

fn options(dry_run: bool, after_message_id: i64, scan_limit: usize) -> PruneOptions {
    PruneOptions {
        completed_before_unix_ms: CUTOFF,
        after_message_id,
        scan_limit,
        dry_run,
    }
}

fn fixture(path: &std::path::Path) -> (SqliteMessageStore, EntityName, PublishTarget) {
    let mut store = SqliteMessageStore::open(path).unwrap();
    let namespace = "demo".parse::<EntityName>().unwrap();
    store.create_namespace(&namespace).unwrap();
    let target = PublishTarget::Topic("work".parse().unwrap());
    store
        .create_entity(&EntityKey::new(namespace.clone(), target.clone()))
        .unwrap();
    for name in ["a", "b"] {
        store
            .create_subscription(&subscription("demo", "work", name, &["work.*"]))
            .unwrap();
    }
    (store, namespace, target)
}

fn add(
    store: &mut SqliteMessageStore,
    namespace: &EntityName,
    target: &PublishTarget,
    key: Option<&str>,
) {
    store
        .publish(
            namespace,
            message_with_key(target.clone(), Bytes::from_static(b"test"), key),
        )
        .unwrap();
}

fn clock() -> SystemTime {
    UNIX_EPOCH + Duration::from_millis(NOW)
}

#[test]
fn retention_preserves_active_and_deduplicated_messages() {
    let dir = tempfile::tempdir().unwrap();
    let (mut store, namespace, target) = fixture(&dir.path().join("spool.db"));
    for key in [Some("keep"), None, None, None, None, None, None] {
        add(&mut store, &namespace, &target, key);
    }
    let other = "other".parse().unwrap();
    let other_target = PublishTarget::Queue("jobs".parse().unwrap());
    store.create_namespace(&other).unwrap();
    store
        .create_entity(&EntityKey::new(other.clone(), other_target.clone()))
        .unwrap();
    add(&mut store, &other, &other_target, None);
    store.connection.execute_batch(
        "UPDATE deliveries SET state='completed', attempt_count=1, completed_at_unix_ms=100000
         WHERE message_id IN (1, 2, 5, 8) OR (message_id=3 AND subscription_name='a');
         UPDATE deliveries SET state='dead_lettered', attempt_count=5, dead_letter_reason='max_attempts',
             dead_lettered_at_unix_ms=100000 WHERE message_id=4;
         UPDATE deliveries SET completed_at_unix_ms=100001 WHERE message_id=5;
         INSERT INTO publish_deduplication (namespace, target_kind, target_name, deduplication_key, message_id)
             VALUES ('demo', 'topic', 'work', 'index-only', 6);
         UPDATE deliveries SET state='completed', attempt_count=1, completed_at_unix_ms=100000 WHERE message_id=6;
         DELETE FROM deliveries WHERE message_id=7;"
    ).unwrap();

    let before = broker_data_snapshot(&store.connection);
    let dry = store
        .prune_at(&namespace, options(true, 0, 2), clock)
        .unwrap();
    assert_eq!(
        (
            dry.scanned_messages,
            dry.eligible_messages,
            dry.eligible_deliveries,
            dry.deleted_deliveries
        ),
        (2, 1, 2, 0)
    );
    assert_eq!(dry.next_after_message_id.as_deref(), Some("2"));
    assert_eq!(broker_data_snapshot(&store.connection), before);

    let mut too_recent = options(false, 0, 2);
    too_recent.completed_before_unix_ms += 1;
    assert!(matches!(
        store.prune_at(&namespace, too_recent, clock),
        Err(StoreError::InvalidPrune)
    ));
    let pruned = store
        .prune_at(&namespace, options(false, 0, 2), clock)
        .unwrap();
    assert_eq!((pruned.deleted_messages, pruned.deleted_deliveries), (1, 2));
    assert_eq!(pruned.next_after_message_id.as_deref(), Some("2"));
    let tail = store
        .prune_at(&namespace, options(false, 2, 100), clock)
        .unwrap();
    assert_eq!((tail.scanned_messages, tail.deleted_messages), (5, 0));
    assert!(tail.next_after_message_id.is_none());
    let ids: Vec<i64> = store
        .connection
        .prepare("SELECT id FROM messages ORDER BY id")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(ids, [1, 3, 4, 5, 6, 7, 8]);

    // A large fan-out should be skipped without blocking an eligible later message.
    for i in 0..999 {
        store
            .create_subscription(&subscription("demo", "work", &format!("x{i}"), &["work.*"]))
            .unwrap();
    }
    add(&mut store, &namespace, &target, None);
    let queue = PublishTarget::Queue("jobs".parse().unwrap());
    store
        .create_entity(&EntityKey::new(namespace.clone(), queue.clone()))
        .unwrap();
    add(&mut store, &namespace, &queue, None);
    store.connection.execute_batch(
        "UPDATE deliveries SET state='completed', attempt_count=1, completed_at_unix_ms=100000 WHERE message_id>=9;"
    ).unwrap();
    let pruned = store
        .prune_at(&namespace, options(false, 8, 100), clock)
        .unwrap();
    assert_eq!(
        (
            pruned.skipped_oversized_fanouts,
            pruned.deleted_messages,
            pruned.deleted_deliveries
        ),
        (1, 1, 1)
    );
}

#[test]
fn retention_rolls_back_on_storage_failure() {
    let dir = tempfile::tempdir().unwrap();
    let (mut store, namespace, target) = fixture(&dir.path().join("spool.db"));
    for _ in 0..2 {
        add(&mut store, &namespace, &target, None);
    }
    store.connection.execute_batch(
        "UPDATE deliveries SET state='completed', attempt_count=1, completed_at_unix_ms=100000;
         CREATE TEMP TRIGGER fail_second BEFORE DELETE ON messages
             WHEN OLD.id=2 BEGIN SELECT RAISE(ABORT, 'test failure after deleting second fan-out'); END;"
    ).unwrap();
    let before = broker_data_snapshot(&store.connection);
    assert!(matches!(
        store.prune_at(&namespace, options(false, 0, 100), clock),
        Err(StoreError::Prune(_))
    ));
    assert_eq!(broker_data_snapshot(&store.connection), before);
    store
        .connection
        .execute_batch("DROP TRIGGER fail_second")
        .unwrap();
    assert_eq!(
        store
            .prune_at(&namespace, options(false, 0, 100), clock)
            .unwrap()
            .deleted_deliveries,
        4
    );
}
