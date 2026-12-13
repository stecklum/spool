use std::time::UNIX_EPOCH;

use bytes::Bytes;

use crate::broker::{message::PublishTarget, resource::EntityKey};

use super::super::tests::{
    broker_data_snapshot, message_with_key, subscription, version_ten_delivery_database,
};
use super::*;

const CUTOFF: i64 = 100_000;
const NOW: u64 = CUTOFF as u64 + 7 * 24 * 60 * 60 * 1000;

fn options(dry_run: bool, after_message_id: i64, scan_limit: usize) -> PruneOptions {
    PruneOptions {
        completed_before_unix_ms: CUTOFF,
        after_message_id,
        scan_limit,
        dry_run,
        preview_token: None,
    }
}

impl SqliteMessageStore {
    fn preview_and_apply(
        &mut self,
        ns: &EntityName,
        after: i64,
        limit: usize,
    ) -> Result<PruneResult, StoreError> {
        let preview = self.prune_at(ns, options(true, after, limit), clock)?;
        self.prune_at(
            ns,
            PruneOptions {
                preview_token: preview.preview_token,
                ..options(false, after, limit)
            },
            clock,
        )
    }

    fn set_window(&mut self, ns: &EntityName, enabled: bool, days: u32) -> RetentionPolicy {
        let revision = self.retention_policy(ns).unwrap().revision;
        self.configure_retention_at(ns, update(enabled, days, revision), "test".into(), clock)
            .unwrap()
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

#[test]
fn retention_preview_token_is_stable() {
    let dir = tempfile::tempdir().unwrap();
    let (mut store, namespace, _) = fixture(&dir.path().join("spool.db"));
    let preview = store
        .prune_at(&namespace, options(true, 0, 100), clock)
        .unwrap();
    assert_eq!(
        preview.preview_token.as_deref(),
        Some("544bb34258e61784b81ac982b57efed67ed90ac2f23cbbd59a71d68e53e77c31")
    );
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

const CHAPTER_59_CANDIDATES: &str = "
SELECT m.id, m.deduplication_key IS NOT NULL OR EXISTS (
    SELECT 1 FROM publish_deduplication p
    WHERE p.namespace = m.namespace AND p.target_kind = m.target_kind
      AND p.target_name = m.target_name AND p.message_id = m.id
)
FROM messages m
WHERE m.namespace = ?1 AND m.id > ?2
ORDER BY m.id
LIMIT ?3";

#[test]
fn retention_indexes_preserve_candidate_page_and_protection() {
    const CURSOR: i64 = 7_800;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("spool.db");
    let db = version_ten_delivery_database(&path);
    db.execute_batch(
        "BEGIN;
         INSERT INTO namespaces VALUES ('other');
         INSERT INTO queues VALUES ('other', 'jobs');
         WITH RECURSIVE ids(id) AS (VALUES (5) UNION ALL SELECT id + 1 FROM ids WHERE id < 8200)
         INSERT INTO messages (
             id, namespace, target_kind, target_name, subject, content_type, payload,
             headers_json, accepted_at_unix_ms, deduplication_key
         )
         SELECT id, CASE id % 2 WHEN 0 THEN 'demo' ELSE 'other' END, 'queue', 'jobs',
             'work.started', 'text/plain', X'01', '[]', 1000,
             CASE WHEN id % 8 IN (0, 1, 4, 5) THEN 'key-' || id END
         FROM ids;
         INSERT INTO publish_deduplication
         SELECT namespace, target_kind, target_name, 'key-' || id, id
         FROM messages WHERE id >= 5 AND id % 8 IN (0, 1, 2, 3);
         INSERT INTO deliveries (
             namespace, message_id, target_kind, target_name, state, attempt_count,
             available_at_unix_ms, completed_at_unix_ms
         )
         SELECT namespace, id, target_kind, target_name, 'completed', 1, 1000, 100000
         FROM messages WHERE id >= 5;
         COMMIT;",
    )
    .unwrap();

    let candidates = |db: &rusqlite::Connection, sql| {
        db.prepare(sql)
            .unwrap()
            .query_map(params!["demo", CURSOR, MAX_SCAN as i64], |row| {
                Ok((row.get::<_, i64>(0)?, row.get::<_, bool>(1)?))
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap()
    };
    let previous = candidates(&db, CHAPTER_59_CANDIDATES);
    drop(db);

    let namespace = "demo".parse().unwrap();
    let mut store = SqliteMessageStore::open(&path).unwrap();
    let page = candidates(&store.connection, CANDIDATES);
    assert_eq!(page, previous);
    let expected: Vec<_> = (7_802..=8_000)
        .step_by(2)
        .map(|id| (id, id % 8 != 6))
        .collect();
    assert_eq!(page, expected);

    let plan = store
        .connection
        .prepare(&format!("EXPLAIN QUERY PLAN {CANDIDATES}"))
        .unwrap()
        .query_map(params!["demo", CURSOR, MAX_SCAN as i64], |row| {
            row.get::<_, String>(3)
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    println!(
        "SQLite {} retention plan:\n{}",
        rusqlite::version(),
        plan.join("\n")
    );
    assert!(plan.iter().any(|step| {
        step.contains("messages_by_namespace_id")
            && step.contains("namespace=?")
            && (step.contains(" AND id>?") || step.contains(" AND rowid>?"))
    }));
    assert!(plan.iter().any(|step| {
        step.contains("deduplication_by_message") && step.contains("message_id=?")
    }));
    assert!(!plan.iter().any(|step| step.contains("TEMP B-TREE")));

    // SQLite also looks up both sets of child rows while deleting each parent.
    let delete_plan = store
        .connection
        .prepare("EXPLAIN QUERY PLAN DELETE FROM messages WHERE namespace=?1 AND id=?2")
        .unwrap()
        .query_map(params!["demo", CURSOR], |row| row.get::<_, String>(3))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    for index in ["deliveries_by_message", "deduplication_by_message"] {
        assert!(
            delete_plan
                .iter()
                .any(|step| step.contains(index) && step.contains("message_id=?")),
            "{delete_plan:?}"
        );
    }

    let before = broker_data_snapshot(&store.connection);
    let dry = store
        .prune_at(&namespace, options(true, CURSOR, MAX_SCAN), clock)
        .unwrap();
    assert_eq!(dry.scanned_messages, MAX_SCAN);
    assert_eq!((dry.eligible_messages, dry.eligible_deliveries), (25, 25));
    assert_eq!((dry.deleted_messages, dry.deleted_deliveries), (0, 0));
    assert_eq!(dry.next_after_message_id.as_deref(), Some("8000"));
    assert_eq!(broker_data_snapshot(&store.connection), before);

    let pruned = store
        .prune_at(
            &namespace,
            PruneOptions {
                preview_token: dry.preview_token,
                ..options(false, CURSOR, MAX_SCAN)
            },
            clock,
        )
        .unwrap();
    assert_eq!(pruned.scanned_messages, MAX_SCAN);
    assert_eq!(
        (pruned.deleted_messages, pruned.deleted_deliveries),
        (25, 25)
    );
    assert_eq!(pruned.next_after_message_id, dry.next_after_message_id);
    let remaining = store
        .connection
        .prepare("SELECT id FROM messages WHERE id > ?1 AND id <= 8000 ORDER BY id")
        .unwrap()
        .query_map([CURSOR], |row| row.get::<_, i64>(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    let expected_remaining: Vec<_> = (7_801..=8_000).filter(|id| id % 8 != 6).collect();
    assert_eq!(remaining, expected_remaining);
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

    let mut too_recent = options(true, 0, 2);
    too_recent.completed_before_unix_ms += 1;
    assert!(matches!(
        store.prune_at(&namespace, too_recent, clock),
        Err(StoreError::InvalidPrune)
    ));
    let pruned = store
        .prune_at(
            &namespace,
            PruneOptions {
                preview_token: dry.preview_token,
                ..options(false, 0, 2)
            },
            clock,
        )
        .unwrap();
    assert_eq!((pruned.deleted_messages, pruned.deleted_deliveries), (1, 2));
    assert_eq!(pruned.next_after_message_id.as_deref(), Some("2"));
    let tail = store.preview_and_apply(&namespace, 2, 100).unwrap();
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
    let pruned = store.preview_and_apply(&namespace, 8, 100).unwrap();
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
fn retention_resumes_at_the_first_fanout_above_the_delivery_budget() {
    let dir = tempfile::tempdir().unwrap();
    let (mut store, namespace, target) = fixture(&dir.path().join("spool.db"));
    for i in 0..498 {
        store
            .create_subscription(&subscription("demo", "work", &format!("x{i}"), &["work.*"]))
            .unwrap();
    }
    for _ in 0..3 {
        add(&mut store, &namespace, &target, None);
    }
    store
        .connection
        .execute_batch(
            "UPDATE deliveries SET state='completed', attempt_count=1, completed_at_unix_ms=100000",
        )
        .unwrap();

    let first = store.preview_and_apply(&namespace, 0, MAX_SCAN).unwrap();
    assert_eq!(first.scanned_messages, 2);
    assert_eq!(
        (first.deleted_messages, first.deleted_deliveries),
        (2, MAX_DELIVERIES)
    );
    let cursor = first.next_after_message_id.unwrap();
    assert_eq!(cursor, "2");
    let remaining: i64 = store
        .connection
        .query_row("SELECT count(*) FROM deliveries", [], |row| row.get(0))
        .unwrap();
    assert_eq!(remaining, 500);

    let tail = store
        .preview_and_apply(&namespace, cursor.parse().unwrap(), MAX_SCAN)
        .unwrap();
    assert_eq!(
        (
            tail.scanned_messages,
            tail.deleted_messages,
            tail.deleted_deliveries
        ),
        (1, 1, 500)
    );
    assert!(tail.next_after_message_id.is_none());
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
        store.preview_and_apply(&namespace, 0, 100),
        Err(StoreError::Prune(_))
    ));
    assert_eq!(broker_data_snapshot(&store.connection), before);
    store
        .connection
        .execute_batch("DROP TRIGGER fail_second")
        .unwrap();
    assert_eq!(
        store
            .preview_and_apply(&namespace, 0, 100)
            .unwrap()
            .deleted_deliveries,
        4
    );
}

fn update(enabled: bool, days: u32, revision: i64) -> RetentionUpdate {
    RetentionUpdate {
        enabled,
        retention_days: days,
        expected_revision: revision,
    }
}

fn status(store: &SqliteMessageStore, namespace: &EntityName) -> serde_json::Value {
    serde_json::to_value(store.retention_policy(namespace).unwrap()).unwrap()
}

#[test]
fn automatic_retention_resumes_a_fixed_scan_and_rechecks_policy() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.db");
    let (mut store, ns, target) = fixture(&path);
    for _ in 0..102 {
        add(&mut store, &ns, &target, None);
    }
    store
        .connection
        .execute_batch(
            "UPDATE deliveries SET state='completed',attempt_count=1,completed_at_unix_ms=100000;
        UPDATE deliveries SET completed_at_unix_ms=100001 WHERE message_id=102;",
        )
        .unwrap();
    let now = NOW as i64;
    let admin = "test".to_owned();
    assert!(matches!(
        store.configure_retention(&ns, update(true, 6, 0), admin.clone()),
        Err(StoreError::InvalidPrune)
    ));
    let initial = store.retention_policy(&ns).unwrap();
    store.set_window(&ns, true, 7);
    store.retention_tick(now).unwrap();
    let first = status(&store, &ns);
    assert_eq!(first["cutoffMs"], CUTOFF);
    assert_eq!(first["deletedMessages"], 100);
    assert_eq!(first["deletedDeliveries"], 200);
    assert!(first["lastScanMs"].is_null());
    drop(store);
    let mut store = SqliteMessageStore::open(&path).unwrap();
    assert_eq!(status(&store, &ns), first);
    add(&mut store, &ns, &target, None);
    store.connection.execute_batch("UPDATE deliveries SET state='completed',attempt_count=1,completed_at_unix_ms=100000 WHERE message_id=103").unwrap();
    store.retention_tick(now + 1_000).unwrap();
    let second = status(&store, &ns);
    assert_eq!(second["scanned"], 102);
    assert_eq!(second["deletedMessages"], 101);
    assert_eq!(second["lastScanMs"], now + 1000);
    assert!(second["cutoffMs"].is_null());
    store.retention_tick(now + 900_999).unwrap();
    assert_eq!(status(&store, &ns), second);
    store.retention_tick(now + 901_000).unwrap();
    assert_eq!(status(&store, &ns)["deletedMessages"], 103);

    for _ in 0..101 {
        add(&mut store, &ns, &target, None);
    }
    store
        .connection
        .execute_batch(
            "UPDATE deliveries SET state='completed',attempt_count=1,completed_at_unix_ms=100000",
        )
        .unwrap();
    store.retention_tick(now + 2_000_000).unwrap();
    assert!(status(&store, &ns)["cutoffMs"].is_number());
    assert!(matches!(
        store.configure_retention(&ns, update(false, 7, initial.revision), admin),
        Err(StoreError::AdminConflict)
    ));
    store.set_window(&ns, true, 30);
    assert!(status(&store, &ns)["cutoffMs"].is_null());
    store.retention_tick(now + 2_001_000).unwrap();
    assert_eq!(status(&store, &ns)["deletedMessages"], 203);
    store.set_window(&ns, false, 30);
    let before = broker_data_snapshot(&store.connection);
    store.retention_tick(now + 90 * 86_400_000).unwrap();
    assert_eq!(broker_data_snapshot(&store.connection), before);
    assert_eq!(
        store
            .connection
            .query_row(
                "SELECT count(*) FROM admin_audit WHERE action LIKE 'retention.%'",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
        3
    );
}

#[test]
fn automatic_retention_rolls_back_backs_off_and_counts_only_committed_work() {
    use opentelemetry::metrics::MeterProvider;
    use opentelemetry_sdk::metrics::{
        InMemoryMetricExporter, SdkMeterProvider,
        data::{AggregatedMetrics, MetricData},
    };
    let dir = tempfile::tempdir().unwrap();
    let (mut store, ns, target) = fixture(&dir.path().join("store.db"));
    let exporter = InMemoryMetricExporter::default();
    let provider = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();
    store.metrics = crate::broker::metrics::BrokerMetrics::new(&provider.meter("spool.broker"));
    for key in [None, Some("protected"), None] {
        add(&mut store, &ns, &target, key);
    }
    let other = "other".parse().unwrap();
    store.create_namespace(&other).unwrap();
    for namespace in [&ns, &other] {
        store.set_window(namespace, true, 7);
    }
    let scoped = policies(&store.connection, "", Some(r#"["other"]"#.into())).unwrap();
    let scoped = serde_json::to_value(scoped).unwrap();
    assert_eq!(scoped["items"].as_array().unwrap().len(), 1);
    assert_eq!(scoped["items"][0]["namespace"], "other");
    store
        .connection
        .execute_batch(
            "UPDATE deliveries SET state='completed',attempt_count=1,completed_at_unix_ms=100000;
        CREATE TEMP TRIGGER fail_cursor BEFORE UPDATE OF cursor_id ON automatic_retention
        WHEN NEW.namespace='demo' BEGIN SELECT RAISE(ABORT,'cursor failed'); END;",
        )
        .unwrap();
    let before = broker_data_snapshot(&store.connection);
    let now = NOW as i64;
    store.retention_tick(now).unwrap();
    assert_eq!(broker_data_snapshot(&store.connection), before);
    let failed = status(&store, &ns);
    assert_eq!(failed["deletedMessages"], 0);
    assert_eq!(failed["lastError"], "sqlite");
    assert_eq!(failed["nextRunMs"], now + 2000);
    store.retention_tick(now + 1000).unwrap();
    assert_eq!(status(&store, &other)["lastScanMs"], now + 1000);
    store
        .connection
        .execute_batch("DROP TRIGGER fail_cursor")
        .unwrap();
    store.retention_tick(now + 2000).unwrap();
    let recovered = status(&store, &ns);
    assert!(recovered["lastError"].is_null());
    assert_eq!(recovered["deletedMessages"], 2);
    assert_eq!(recovered["deletedDeliveries"], 4);
    provider.force_flush().unwrap();
    let metrics = exporter.get_finished_metrics().unwrap();
    for (suffix, expected) in [
        ("failures", 1),
        ("batches", 2),
        ("messages.deleted", 2),
        ("deliveries.deleted", 4),
        ("messages.scanned", 3),
    ] {
        let name = format!("spool.broker.retention.{suffix}");
        let metric = metrics
            .iter()
            .flat_map(|r| r.scope_metrics())
            .flat_map(|s| s.metrics())
            .find(|m| m.name() == name)
            .unwrap();
        let AggregatedMetrics::U64(MetricData::Sum(sum)) = metric.data() else {
            panic!("expected counter")
        };
        assert_eq!(
            sum.data_points().next().unwrap().value(),
            expected,
            "{name}"
        );
    }
}

#[test]
fn retention_rejects_replaced_page_even_when_totals_match() {
    let dir = tempfile::tempdir().unwrap();
    let (mut store, ns, target) = fixture(&dir.path().join("store.db"));
    for _ in 0..2 {
        add(&mut store, &ns, &target, None);
    }
    store
        .connection
        .execute_batch(
            "UPDATE deliveries SET state='completed',attempt_count=1,
        completed_at_unix_ms=CASE WHEN message_id=1 THEN 1 ELSE 100000 END",
        )
        .unwrap();
    let preview = store.prune_at(&ns, options(true, 0, 1), clock).unwrap();
    assert_eq!(
        (preview.eligible_messages, preview.eligible_deliveries),
        (1, 2)
    );
    assert!(matches!(
        store.prune_at(&ns, options(false, 0, 1), clock),
        Err(StoreError::InvalidPrune)
    ));
    store.set_window(&ns, true, 30);
    let automatic_time = clock() + Duration::from_millis(23 * 86_400_000 - 1);
    store
        .retention_tick(system_time_to_unix_ms(automatic_time).unwrap())
        .unwrap();
    assert_eq!(status(&store, &ns)["deletedMessages"], 1);
    let before = broker_data_snapshot(&store.connection);
    let apply = PruneOptions {
        preview_token: preview.preview_token,
        ..options(false, 0, 1)
    };
    assert!(matches!(
        store.prune_at(&ns, apply, || automatic_time),
        Err(StoreError::AdminConflict)
    ));
    assert_eq!(broker_data_snapshot(&store.connection), before);
    let fresh = store
        .prune_at(&ns, options(true, 0, 1), || automatic_time)
        .unwrap();
    assert_eq!((fresh.eligible_messages, fresh.eligible_deliveries), (1, 2));
    let apply = PruneOptions {
        preview_token: fresh.preview_token,
        ..options(false, 0, 1)
    };
    assert_eq!(
        store
            .prune_at(&ns, apply, || automatic_time)
            .unwrap()
            .deleted_messages,
        1
    );
}

#[test]
fn retention_revisions_survive_namespace_reuse() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = SqliteMessageStore::open(&dir.path().join("store.db")).unwrap();
    let ns = "demo".parse().unwrap();
    store.create_namespace(&ns).unwrap();
    let initial = store.retention_policy(&ns).unwrap();
    let old = store.set_window(&ns, true, 7);
    store
        .connection
        .execute("DELETE FROM namespaces WHERE name='demo'", [])
        .unwrap();
    store.create_namespace(&ns).unwrap();
    assert!(matches!(
        store.configure_retention(&ns, update(true, 8, initial.revision), "test".into()),
        Err(StoreError::AdminConflict)
    ));
    store.set_window(&ns, true, 365);
    assert!(matches!(
        store.configure_retention(&ns, update(true, 8, old.revision), "test".into()),
        Err(StoreError::AdminConflict)
    ));
    assert_eq!(store.retention_policy(&ns).unwrap().retention_days, 365);
}

#[test]
fn retention_policy_edits_do_not_starve_waiting_namespaces() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = SqliteMessageStore::open(&dir.path().join("store.db")).unwrap();
    let alpha = "alpha".parse().unwrap();
    let beta = "beta".parse().unwrap();
    for ns in [&alpha, &beta] {
        store.create_namespace(ns).unwrap();
        store.set_window(ns, true, 7);
    }
    store.retention_tick(NOW as i64).unwrap();
    assert!(status(&store, &alpha)["lastScanMs"].is_number());
    // Even edits during the same millisecond must queue behind waiting work.
    store.set_window(&alpha, true, 8);
    store.retention_tick(NOW as i64 + 1000).unwrap();
    assert_eq!(status(&store, &beta)["lastScanMs"], NOW + 1000);
}
