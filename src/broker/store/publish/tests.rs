use std::time::{Duration, Instant};

use bytes::Bytes;
use rusqlite::{Connection, params};
use tokio::time::timeout;

use crate::broker::message::{MessageHeaders, MessageMetadata};

use super::super::actor::start_message_store;
use super::super::system_time_to_unix_ms;
use super::super::tests::subscription;
use super::*;

fn message(target: PublishTarget, payload: &'static [u8], key: Option<&str>) -> NewMessage {
    let headers = MessageHeaders::try_from_entries(vec![
        ("source".into(), "spool-test".into()),
        ("schema-version".into(), "1".into()),
    ])
    .unwrap();
    let metadata =
        MessageMetadata::try_new(headers, Some("request-42".into()), key.map(str::to_owned))
            .unwrap();
    NewMessage::try_new(
        target,
        "work.check_requested".parse().unwrap(),
        "application/octet-stream".parse().unwrap(),
        Bytes::from_static(payload),
        metadata,
    )
    .unwrap()
}

fn created(outcome: PublishOutcome) -> PublishReceipt {
    match outcome {
        PublishOutcome::Created(receipt) => receipt,
        PublishOutcome::Existing(_) => panic!("expected a newly created publication"),
    }
}

fn counts(connection: &Connection) -> [i64; 3] {
    connection
        .query_row(
            "SELECT (SELECT count(*) FROM messages), (SELECT count(*) FROM deliveries),
                (SELECT count(*) FROM publish_deduplication)",
            [],
            |row| Ok([row.get(0)?, row.get(1)?, row.get(2)?]),
        )
        .unwrap()
}

fn create_topic(
    store: &mut SqliteMessageStore,
    namespace: &EntityName,
    topic: &str,
    subscriptions: &[(&str, &[&str])],
) -> PublishTarget {
    let target = PublishTarget::Topic(topic.parse().unwrap());
    store
        .create_entity(&EntityKey::new(namespace.clone(), target.clone()))
        .unwrap();
    for (name, filters) in subscriptions {
        store
            .create_subscription(&subscription(namespace.as_str(), topic, name, filters))
            .unwrap();
    }
    target
}

#[test]
fn publishing_to_queue_creates_exactly_one_delivery() {
    let directory = tempfile::tempdir().unwrap();
    let mut store = SqliteMessageStore::open(&directory.path().join("spool.db")).unwrap();
    let namespace: EntityName = "quantabudget".parse().unwrap();
    store.create_namespace(&namespace).unwrap();
    let target = PublishTarget::Queue("exports".parse().unwrap());
    store
        .create_entity(&EntityKey::new(namespace.clone(), target.clone()))
        .unwrap();
    let expected = message(target, b"\0\xff", None);
    let receipt = created(store.publish(&namespace, expected.clone()).unwrap());
    let id = message_id_to_sql(receipt.message_id()).unwrap();
    let available_at = system_time_to_unix_ms(receipt.accepted_at()).unwrap();
    assert_eq!(receipt.delivery_count(), 1);
    assert_eq!(counts(&store.connection), [1, 1, 0]);

    let delivery = store
        .connection
        .query_row(
            "SELECT queue_name, subscription_name, state, attempt_count, available_at_unix_ms
         FROM deliveries WHERE namespace = ?1 AND message_id = ?2 AND target_kind = 'queue'",
            params![namespace.as_str(), id],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, Option<String>>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, i64>(4)?,
                ))
            },
        )
        .unwrap();
    assert_eq!(
        delivery,
        ("exports".into(), None, "available".into(), 0, available_at)
    );
    let stored = store
        .get_message(&namespace, receipt.message_id())
        .unwrap()
        .unwrap();
    assert!(stored.message() == &expected);
    assert_eq!(stored.accepted_at(), receipt.accepted_at());

    let duplicate = store.connection.execute(
        INSERT_DELIVERY,
        params![
            namespace.as_str(),
            id,
            "queue",
            "exports",
            Option::<&str>::None,
            available_at,
            None::<i64>
        ],
    );
    assert!(
        matches!(duplicate, Err(rusqlite::Error::SqliteFailure(error, _)) if error.extended_code == rusqlite::ffi::SQLITE_CONSTRAINT_UNIQUE)
    );
    let missing = message(
        PublishTarget::Queue("missing".parse().unwrap()),
        b"missing",
        None,
    );
    assert!(matches!(
        store.publish(&namespace, missing),
        Err(StoreError::TargetNotFound)
    ));
    assert_eq!(counts(&store.connection), [1, 1, 0]);
}

#[test]
fn topic_publish_creates_deliveries_only_for_matching_subscriptions() {
    let directory = tempfile::tempdir().unwrap();
    let mut store = SqliteMessageStore::open(&directory.path().join("spool.db")).unwrap();
    let namespace: EntityName = "veyra".parse().unwrap();
    store.create_namespace(&namespace).unwrap();
    let target = create_topic(
        &mut store,
        &namespace,
        "work",
        &[
            ("notifications", &["work.check_requested"]),
            ("integrations", &["work.*", "work.check_requested"]),
            ("audit", &["*"]),
            ("completed-work", &["work.completed"]),
        ],
    );
    let receipt = created(
        store
            .publish(&namespace, message(target, b"work", None))
            .unwrap(),
    );
    assert_eq!(receipt.delivery_count(), 3);
    let id = message_id_to_sql(receipt.message_id()).unwrap();
    let available_at = system_time_to_unix_ms(receipt.accepted_at()).unwrap();
    let mut query = store.connection.prepare(
        "SELECT subscription_name FROM deliveries
         WHERE namespace = ?1 AND message_id = ?2 AND target_kind = 'topic' AND target_name = 'work'
           AND queue_name IS NULL AND state = 'available' AND attempt_count = 0 AND available_at_unix_ms = ?3
         ORDER BY subscription_name",
    ).unwrap();
    let subscriptions = query
        .query_map(params![namespace.as_str(), id, available_at], |row| {
            row.get::<_, String>(0)
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(subscriptions, ["audit", "integrations", "notifications"]);
    drop(query);

    let duplicate = store.connection.execute(
        INSERT_DELIVERY,
        params![
            namespace.as_str(),
            id,
            "topic",
            "work",
            "audit",
            available_at,
            None::<i64>
        ],
    );
    assert!(
        matches!(duplicate, Err(rusqlite::Error::SqliteFailure(error, _)) if error.extended_code == rusqlite::ffi::SQLITE_CONSTRAINT_UNIQUE)
    );

    let missing_subscription = store.connection.execute(
        INSERT_DELIVERY,
        params![
            namespace.as_str(),
            id,
            "topic",
            "work",
            "missing",
            available_at,
            None::<i64>
        ],
    );
    assert!(
        matches!(missing_subscription, Err(rusqlite::Error::SqliteFailure(error, _)) if error.extended_code == rusqlite::ffi::SQLITE_CONSTRAINT_FOREIGNKEY)
    );

    let unmatched = create_topic(
        &mut store,
        &namespace,
        "other",
        &[("other-audit", &["other.*"])],
    );
    let wrong_topic = store.connection.execute(
        INSERT_DELIVERY,
        params![
            namespace.as_str(),
            id,
            "topic",
            "other",
            "other-audit",
            available_at,
            None::<i64>
        ],
    );
    assert!(
        matches!(wrong_topic, Err(rusqlite::Error::SqliteFailure(error, _)) if error.extended_code == rusqlite::ffi::SQLITE_CONSTRAINT_FOREIGNKEY)
    );
    assert!(matches!(
        store.publish(
            &namespace,
            message(unmatched, b"work", Some("unmatched-42"))
        ),
        Err(StoreError::NoMatchingSubscriptions)
    ));
    let missing = message(
        PublishTarget::Topic("missing".parse().unwrap()),
        b"work",
        None,
    );
    assert!(matches!(
        store.publish(&namespace, missing),
        Err(StoreError::TargetNotFound)
    ));
    assert_eq!(counts(&store.connection), [1, 3, 0]);
}

#[test]
fn publish_deduplication_survives_reopen_and_subscription_changes() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("spool.db");
    let mut store = SqliteMessageStore::open(&path).unwrap();
    let namespace: EntityName = "veyra".parse().unwrap();
    store.create_namespace(&namespace).unwrap();
    let target = create_topic(&mut store, &namespace, "work", &[("audit", &["*"])]);
    let key = Some("work-check-123");
    let original = message(target.clone(), b"\0work", key);
    let receipt = created(store.publish(&namespace, original.clone()).unwrap());
    assert_eq!(receipt.delivery_count(), 1);
    assert_eq!(
        store.publish(&namespace, original.clone()).unwrap(),
        PublishOutcome::Existing(receipt.clone())
    );

    let changed_subject = NewMessage::try_new(
        target.clone(),
        "work.completed".parse().unwrap(),
        original.content_type().clone(),
        original.payload().clone(),
        original.metadata().clone(),
    )
    .unwrap();
    for different in [message(target, b"\0different", key), changed_subject] {
        assert!(matches!(
            store.publish(&namespace, different),
            Err(StoreError::DeduplicationConflict)
        ));
    }
    assert_eq!(counts(&store.connection), [1, 1, 1]);
    drop(store);

    let mut store = SqliteMessageStore::open(&path).unwrap();
    store
        .create_subscription(&subscription("veyra", "work", "notifications", &["work.*"]))
        .unwrap();
    assert_eq!(
        store.publish(&namespace, original.clone()).unwrap(),
        PublishOutcome::Existing(receipt.clone())
    );
    assert_eq!(counts(&store.connection), [1, 1, 1]);
    let subscription_name: String = store
        .connection
        .query_row(
            "SELECT subscription_name FROM deliveries WHERE message_id = ?1",
            [message_id_to_sql(receipt.message_id()).unwrap()],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(subscription_name, "audit");

    let other_target = create_topic(&mut store, &namespace, "goals", &[("audit", &["*"])]);
    let other_namespace = "quantabudget".parse().unwrap();
    store.create_namespace(&other_namespace).unwrap();
    let other_namespace_target =
        create_topic(&mut store, &other_namespace, "work", &[("audit", &["*"])]);
    let same_named_queue = PublishTarget::Queue("work".parse().unwrap());
    store
        .create_entity(&EntityKey::new(namespace.clone(), same_named_queue.clone()))
        .unwrap();
    let mut previous_id = receipt.message_id().as_u64();
    for (scope_namespace, target) in [
        (&namespace, other_target),
        (&other_namespace, other_namespace_target),
        (&namespace, same_named_queue),
    ] {
        let receipt = created(
            store
                .publish(scope_namespace, message(target, b"\0work", key))
                .unwrap(),
        );
        assert!(receipt.message_id().as_u64() > previous_id);
        previous_id = receipt.message_id().as_u64();
    }
    assert_eq!(counts(&store.connection), [4, 4, 4]);

    store
        .connection
        .execute(
            "DELETE FROM deliveries WHERE message_id = ?1",
            [message_id_to_sql(receipt.message_id()).unwrap()],
        )
        .unwrap();
    assert!(matches!(
        store.publish(&namespace, original),
        Err(StoreError::InvalidStoredData {
            field: "publish_deduplication.delivery_count",
            ..
        })
    ));
    assert_eq!(counts(&store.connection), [4, 3, 4]);
}

#[test]
fn publish_rolls_back_message_deliveries_and_deduplication() {
    let directory = tempfile::tempdir().unwrap();
    let mut store = SqliteMessageStore::open(&directory.path().join("spool.db")).unwrap();
    let namespace: EntityName = "veyra".parse().unwrap();
    store.create_namespace(&namespace).unwrap();
    let target = create_topic(
        &mut store,
        &namespace,
        "work",
        &[("audit", &["*"]), ("notifications", &["work.*"])],
    );
    let original = message(target, b"work", Some("work-check-123"));

    store.connection.execute_batch(
        "CREATE TEMP TRIGGER fail_delivery_insert
         BEFORE INSERT ON main.deliveries
         WHEN NEW.subscription_name = 'notifications' AND EXISTS (
             SELECT 1 FROM deliveries WHERE message_id = NEW.message_id AND subscription_name = 'audit'
         )
         BEGIN
             SELECT RAISE(ABORT, 'simulated delivery insertion failure');
         END;",
    ).unwrap();
    let error = store.publish(&namespace, original.clone()).unwrap_err();
    assert!(matches!(error, StoreError::Publish(_)));
    assert!(
        error
            .to_string()
            .contains("simulated delivery insertion failure")
    );
    assert_eq!(counts(&store.connection), [0, 0, 0]);

    store
        .connection
        .execute_batch(
            "DROP TRIGGER fail_delivery_insert;
         CREATE TEMP TRIGGER fail_deduplication_insert
         BEFORE INSERT ON main.publish_deduplication
         BEGIN
             SELECT RAISE(ABORT, 'simulated deduplication insertion failure');
         END;",
        )
        .unwrap();
    let error = store.publish(&namespace, original.clone()).unwrap_err();
    assert!(matches!(error, StoreError::Publish(_)));
    assert!(
        error
            .to_string()
            .contains("simulated deduplication insertion failure")
    );
    assert_eq!(counts(&store.connection), [0, 0, 0]);

    store
        .connection
        .execute_batch("DROP TRIGGER fail_deduplication_insert;")
        .unwrap();
    let receipt = created(store.publish(&namespace, original).unwrap());
    assert_eq!(receipt.delivery_count(), 2);
    assert_eq!(counts(&store.connection), [1, 2, 1]);
}

#[test]
fn message_store_actor_deduplicates_concurrent_publishes() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("spool.db");
    let namespace: EntityName = "veyra".parse().unwrap();
    let target = PublishTarget::Topic("work".parse().unwrap());
    let expected = message(target.clone(), b"work", Some("work-check-123"));
    let deadline = Duration::from_secs(10);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let (receipt, shutdown) = runtime.block_on(async {
        let (handle, worker) = timeout(deadline, start_message_store(path.clone()))
            .await
            .expect("storage worker startup timed out")
            .unwrap();
        let receipt = timeout(deadline, async {
            handle.create_namespace(namespace.clone()).await.unwrap();
            handle
                .create_entity(EntityKey::new(namespace.clone(), target))
                .await
                .unwrap();
            for definition in [
                subscription("veyra", "work", "audit", &["*"]),
                subscription(
                    "veyra",
                    "work",
                    "integrations",
                    &["work.*", "work.check_requested"],
                ),
                subscription("veyra", "work", "completed-work", &["work.completed"]),
            ] {
                handle.create_subscription(definition).await.unwrap();
            }
            let publish_task = || {
                let handle = handle.clone();
                let namespace = namespace.clone();
                let message = expected.clone();
                tokio::spawn(async move { handle.publish(namespace, message).await })
            };
            let (first, second) = tokio::join!(publish_task(), publish_task());
            match (first.unwrap().unwrap(), second.unwrap().unwrap()) {
                (PublishOutcome::Created(created), PublishOutcome::Existing(existing))
                | (PublishOutcome::Existing(existing), PublishOutcome::Created(created)) => {
                    assert_eq!(created, existing);
                    created
                }
                outcomes => panic!("expected one Created and one Existing, got {outcomes:?}"),
            }
        })
        .await
        .expect("concurrent publishes timed out");
        drop(handle);
        (receipt, timeout(deadline, worker.join()).await)
    });
    runtime.shutdown_timeout(Duration::from_secs(1));
    shutdown
        .expect("storage worker shutdown timed out")
        .unwrap();

    let store = SqliteMessageStore::open(&path).unwrap();
    assert_eq!(receipt.delivery_count(), 2);
    assert_eq!(counts(&store.connection), [1, 2, 1]);
    let stored = store
        .get_message(&namespace, receipt.message_id())
        .unwrap()
        .unwrap();
    assert_eq!(stored.accepted_at(), receipt.accepted_at());
    assert!(stored.message() == &expected);
}

#[test]
#[ignore = "manual transactional publish performance benchmark"]
fn benchmark_transactional_publishing() {
    const WARMUP: usize = 100;
    const MEASURED: usize = 5_000;
    static PAYLOAD: [u8; 1_024] = [0; 1_024];

    let workloads = [
        ("Low-level INSERT", 0, false),
        ("Queue-Publish", 1, false),
        ("Topic-Publish (3 Subscriptions)", 3, false),
        ("Topic-Publish (10 Subscriptions)", 10, false),
        ("Queue-Publish (eindeutiger Dedup-Key)", 1, true),
    ];
    let directory = tempfile::tempdir().unwrap();
    let namespace: EntityName = "veyra".parse().unwrap();

    println!("SQLite {} | WAL | synchronous=FULL", rusqlite::version());
    println!("Datenbankverzeichnis: {}", directory.path().display());
    println!(
        "{} Byte Payload | {WARMUP} Warm-up | {MEASURED} gemessen | 1 Message pro Transaktion",
        PAYLOAD.len()
    );
    println!(
        "| Workload | Dauer (ms) | Nachrichten/s | P50 (µs) | P95 (µs) | P99 (µs) | Max (µs) |"
    );
    println!("| --- | ---: | ---: | ---: | ---: | ---: | ---: |");

    for (index, (label, delivery_count, unique_key)) in workloads.into_iter().enumerate() {
        let path = directory.path().join(format!("workload-{index}.db"));
        let mut store = SqliteMessageStore::open(&path).unwrap();
        store.create_namespace(&namespace).unwrap();
        let mode: String = store
            .connection
            .pragma_query_one(None, "journal_mode")
            .unwrap();
        let synchronous: i64 = store
            .connection
            .pragma_query_one(None, "synchronous")
            .unwrap();
        assert_eq!(mode, "wal");
        assert_eq!(synchronous, 2);

        let target = if delivery_count <= 1 {
            let queue = PublishTarget::Queue("exports".parse().unwrap());
            store
                .create_entity(&EntityKey::new(namespace.clone(), queue.clone()))
                .unwrap();
            queue
        } else {
            let names: Vec<_> = (0..delivery_count)
                .map(|index| format!("subscription-{index}"))
                .collect();
            let filters: &[&str] = &["work.*"];
            let subscriptions: Vec<_> = names.iter().map(|name| (name.as_str(), filters)).collect();
            create_topic(&mut store, &namespace, "work", &subscriptions)
        };

        // Prepare inputs for every workload before timing, including unique keys for the warm-up.
        let prototype = message(target.clone(), &PAYLOAD, None);
        let mut inputs = (0..WARMUP + MEASURED)
            .map(|index| {
                if unique_key {
                    let key = format!("benchmark-{index}");
                    message(target.clone(), &PAYLOAD, Some(&key))
                } else {
                    prototype.clone()
                }
            })
            .collect::<Vec<_>>()
            .into_iter();
        let mut write = |message| {
            if delivery_count == 0 {
                store.insert_message(&namespace, message).unwrap();
            } else {
                let receipt = created(store.publish(&namespace, message).unwrap());
                assert_eq!(receipt.delivery_count(), delivery_count);
            }
        };
        for input in inputs.by_ref().take(WARMUP) {
            write(input);
        }

        let mut latencies = Vec::with_capacity(MEASURED);
        let started = Instant::now();
        for input in inputs {
            let operation_started = Instant::now();
            write(input);
            latencies.push(operation_started.elapsed());
        }
        let elapsed = started.elapsed();

        let total = i64::try_from(WARMUP + MEASURED).unwrap();
        assert_eq!(
            counts(&store.connection),
            [
                total,
                total * i64::try_from(delivery_count).unwrap(),
                if unique_key { total } else { 0 },
            ]
        );
        latencies.sort_unstable();
        let micros = |latency: Duration| latency.as_secs_f64() * 1_000_000.0;
        let percentile =
            |rank: usize| micros(latencies[(latencies.len() * rank).div_ceil(100) - 1]);
        println!(
            "| {label} | {:.3} | {:.2} | {:.3} | {:.3} | {:.3} | {:.3} |",
            elapsed.as_secs_f64() * 1_000.0,
            MEASURED as f64 / elapsed.as_secs_f64(),
            percentile(50),
            percentile(95),
            percentile(99),
            micros(*latencies.last().unwrap()),
        );
        use crate::broker::benchmark_support::{Measurements, report};
        report(
            "sqlite-historical-transactional-publishing",
            serde_json::json!({"workload": label, "warmupOperations": WARMUP, "measuredOperations": MEASURED,
                "payloadBytes": PAYLOAD.len(), "fanOut": delivery_count, "uniqueDedupKey": unique_key}),
            Measurements {
                latencies,
                messages: MEASURED,
                deliveries: MEASURED * delivery_count,
            }
            .summary(elapsed),
        );
    }
}

#[test]
fn publish_preserves_original_ttl_across_deduplication_and_restart() {
    use crate::broker::message::MessageTtl;
    use std::time::SystemTime;

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("spool.db");
    let mut store = SqliteMessageStore::open(&path).unwrap();
    let namespace: EntityName = "veyra".parse().unwrap();
    store.create_namespace(&namespace).unwrap();
    let target = PublishTarget::Queue("jobs".parse().unwrap());
    store
        .create_entity(&EntityKey::new(namespace.clone(), target.clone()))
        .unwrap();
    let without_ttl = message(target, b"short-lived", Some("request"));
    let ttl = MessageTtl::try_from(1_000).unwrap();
    let original = without_ttl.clone().with_ttl(ttl);
    let receipt = created(store.publish(&namespace, original.clone()).unwrap());
    assert_eq!(receipt.delivery_count(), 1);
    let sql_id = super::super::message_id_to_sql(receipt.message_id()).unwrap();
    let stored_expiration = |connection: &Connection| -> (i64, i64) {
        connection
            .query_row(
                "SELECT ttl_ms, expires_at_unix_ms FROM messages WHERE id = ?1",
                [sql_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap()
    };
    let expiry = receipt.accepted_at() + Duration::from_millis(ttl.as_millis());
    let original_expiration = (1_000, system_time_to_unix_ms(expiry).unwrap());
    assert_eq!(stored_expiration(&store.connection), original_expiration);
    drop(store);

    let mut store = SqliteMessageStore::open(&path).unwrap();
    let stored = store
        .get_message(&namespace, receipt.message_id())
        .unwrap()
        .unwrap();
    assert_eq!(stored.id(), receipt.message_id());
    assert_eq!(stored.accepted_at(), receipt.accepted_at());
    assert_eq!(stored.message().ttl(), Some(ttl));
    assert!(stored.message() == &original);
    assert_eq!(stored_expiration(&store.connection), original_expiration);
    assert_eq!(
        store.publish(&namespace, original.clone()).unwrap(),
        PublishOutcome::Existing(receipt.clone()),
    );

    if let Ok(remaining) = expiry.duration_since(SystemTime::now()) {
        std::thread::sleep(remaining);
    }
    assert!(SystemTime::now() >= expiry);
    assert_eq!(
        store.publish(&namespace, original.clone()).unwrap(),
        PublishOutcome::Existing(receipt.clone()),
    );
    assert!(matches!(
        store.publish(
            &namespace,
            without_ttl
                .clone()
                .with_ttl(MessageTtl::try_from(2_000).unwrap())
        ),
        Err(StoreError::DeduplicationConflict)
    ));
    assert!(matches!(
        store.publish(&namespace, without_ttl),
        Err(StoreError::DeduplicationConflict)
    ));
    assert_eq!(counts(&store.connection), [1, 1, 1]);
    assert_eq!(stored_expiration(&store.connection), original_expiration);

    let low_level = store.insert_message(&namespace, original.clone()).unwrap();
    let fetched = store
        .get_message(&namespace, low_level.id())
        .unwrap()
        .unwrap();
    assert_eq!(fetched.accepted_at(), low_level.accepted_at());
    assert!(fetched.message() == &original);
}

#[test]
fn delivery_expiration_remains_consistent() {
    use crate::broker::message::MessageTtl;

    let dir = tempfile::tempdir().unwrap();
    let mut store = SqliteMessageStore::open(&dir.path().join("spool.db")).unwrap();
    let ns: EntityName = "demo".parse().unwrap();
    store.create_namespace(&ns).unwrap();
    let queue = PublishTarget::Queue("jobs".parse().unwrap());
    store
        .create_entity(&EntityKey::new(ns.clone(), queue.clone()))
        .unwrap();
    let topic = create_topic(&mut store, &ns, "work", &[("a", &["*"]), ("b", &["*"])]);
    for (target, ttl) in [
        (queue.clone(), None),
        (queue, Some(1_000)),
        (topic, Some(3_000)),
    ] {
        let mut input = message(target, b"payload", None);
        if let Some(ttl) = ttl {
            input = input.with_ttl(MessageTtl::try_from(ttl).unwrap());
        }
        store.publish(&ns, input).unwrap();
    }
    let inconsistent = |store: &SqliteMessageStore| {
        store
            .connection
            .query_row(
                "SELECT count(*) FROM deliveries d JOIN messages m ON m.id=d.message_id
             WHERE d.message_expires_at_unix_ms IS NOT m.expires_at_unix_ms",
                [],
                |row| row.get::<_, i64>(0),
            )
            .unwrap()
    };
    assert_eq!(counts(&store.connection), [3, 4, 0]);
    assert_eq!(inconsistent(&store), 0);
    assert!(matches!(
        store.connection.execute(
            INSERT_DELIVERY,
            params!["demo", 2, "queue", "jobs", None::<String>, 0, None::<i64>],
        ),
        Err(rusqlite::Error::SqliteFailure(error, _))
            if error.extended_code == rusqlite::ffi::SQLITE_CONSTRAINT_TRIGGER
    ));
    for sql in [
        "UPDATE deliveries SET message_expires_at_unix_ms=NULL WHERE message_id=3",
        "UPDATE deliveries SET message_id=1 WHERE message_id=2",
    ] {
        assert!(store.connection.execute(sql, []).is_err());
    }
    assert_eq!(
        store
            .connection
            .execute(
                "UPDATE messages SET ttl_ms=NULL, expires_at_unix_ms=NULL WHERE id=3",
                [],
            )
            .unwrap(),
        1
    );
    assert_eq!(store.connection.execute(
        "UPDATE messages SET ttl_ms=5000, expires_at_unix_ms=accepted_at_unix_ms+5000 WHERE id=3", [],
    ).unwrap(), 1);
    assert_eq!(inconsistent(&store), 0);
}

#[test]
fn publish_group_preserves_independent_outcomes() {
    use crate::broker::message::MessageTtl;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("spool.db");
    let mut store = SqliteMessageStore::open(&path).unwrap();
    let ns: EntityName = "demo".parse().unwrap();
    let missing_ns = "missing".parse().unwrap();
    store.create_namespace(&ns).unwrap();
    let fanout = create_topic(&mut store, &ns, "work", &[("a", &["*"]), ("b", &["*"])]);
    let unmatched = create_topic(&mut store, &ns, "other", &[("c", &["other.*"])]);
    let ttl = MessageTtl::try_from(60_000).unwrap();
    let input = message(fanout.clone(), b"first", Some("stable")).with_ttl(ttl);
    let conflict = message(fanout.clone(), b"different", Some("stable")).with_ttl(ttl);
    let missing = message(
        PublishTarget::Queue("missing".parse().unwrap()),
        b"missing",
        None,
    );
    let no_match = message(unmatched, b"unmatched", None);
    let second = message(fanout.clone(), b"second", None);
    let results = store
        .publish_group(
            [
                (&ns, &input),
                (&ns, &input),
                (&ns, &conflict),
                (&ns, &missing),
                (&missing_ns, &input),
                (&ns, &no_match),
                (&ns, &second),
            ]
            .into_iter(),
        )
        .unwrap();
    let Ok(PublishOutcome::Created(receipt)) = &results[0] else {
        panic!("expected Created")
    };
    assert_eq!(receipt.delivery_count(), 2);
    assert!(matches!(&results[1], Ok(PublishOutcome::Existing(existing)) if existing == receipt));
    assert!(matches!(results[2], Err(StoreError::DeduplicationConflict)));
    assert!(matches!(results[3], Err(StoreError::TargetNotFound)));
    assert!(matches!(results[4], Err(StoreError::NamespaceNotFound)));
    assert!(matches!(
        results[5],
        Err(StoreError::NoMatchingSubscriptions)
    ));
    assert!(
        matches!(&results[6], Ok(PublishOutcome::Created(receipt)) if receipt.delivery_count() == 2)
    );
    assert_eq!(counts(&store.connection), [2, 4, 1]);
    assert!(
        store
            .get_message(&ns, receipt.message_id())
            .unwrap()
            .unwrap()
            .message()
            == &input
    );

    store
        .connection
        .execute_batch(
            "CREATE TEMP TRIGGER fail_insert BEFORE INSERT ON deliveries
         WHEN EXISTS (SELECT 1 FROM messages WHERE id=NEW.message_id AND payload=X'6661696c')
         BEGIN SELECT RAISE(ABORT, 'test group failure'); END;",
        )
        .unwrap();
    let good = message(fanout.clone(), b"good", Some("rolled-back"));
    let failure = message(fanout, b"fail", None);
    assert!(matches!(
        store.publish_group([(&ns, &good), (&ns, &failure)].into_iter()),
        Err(StoreError::Publish(_))
    ));
    drop(store);
    let store = SqliteMessageStore::open(&path).unwrap();
    assert_eq!(counts(&store.connection), [2, 4, 1]);
}
