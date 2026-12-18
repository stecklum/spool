use super::*;
use crate::broker::message::MessageTtl;
use crate::broker::store::{insert_message_at, projection, publish::insert_deliveries};

fn keyed(target: &PublishTarget, payload: &'static [u8]) -> NewMessage {
    message_with_key(target.clone(), Bytes::from_static(payload), None)
        .with_ordering_key("x".into())
        .unwrap()
}

fn settlement(ns: &EntityName, item: &LeasedDelivery) -> LeaseSettlement {
    LeaseSettlement::new(ns.clone(), item.id(), item.lease().token())
}

fn future() -> u64 {
    system_time_to_unix_ms(SystemTime::now()).unwrap() as u64 + 60_000
}

#[test]
fn ordering_promotion_starts_ready_age_without_advancing_future_schedules() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = SqliteMessageStore::open(&dir.path().join("spool.db")).unwrap();
    let ns = "demo".parse().unwrap();
    store.create_namespace(&ns).unwrap();
    let (target, queue) = create_queue(&mut store, &ns, "jobs");
    let at = future() + 3_600_000;
    store
        .publish(&ns, keyed(&target, b"head").with_schedule(at as i64))
        .unwrap();
    store.publish(&ns, keyed(&target, b"next")).unwrap();
    store
        .publish(
            &ns,
            keyed(&target, b"later").with_schedule(at as i64 + 5000),
        )
        .unwrap();
    let counts = |store: &SqliteMessageStore, now| {
        let db = &store.connection;
        let clock = target_clock(db, &ns, &queue, now).unwrap();
        projection::target_counts(db, "demo", "queue", "jobs", None, clock)
            .unwrap()
            .counts
    };
    let head = receive_at(&mut store, &ns, &queue, at);
    let before = counts(&store, at as i64 + 499);
    assert_eq!(
        (before.ready, before.ordering_blocked, before.scheduled),
        (0, 1, 1)
    );
    assert_eq!(before.oldest_ready_age_ms, None);
    store
        .complete_with_clock(&ConsumerAccess::Trusted, &settlement(&ns, &head), || {
            time(at + 500)
        })
        .unwrap();
    let after = counts(&store, at as i64 + 500);
    assert_eq!(
        (after.ready, after.ordering_blocked, after.scheduled),
        (1, 0, 1)
    );
    assert_eq!(after.oldest_ready_age_ms, Some(0));
    assert_eq!(
        counts(&store, at as i64 + 700).oldest_ready_age_ms,
        Some(200)
    );
    let next = receive_at(&mut store, &ns, &queue, at + 800);
    store
        .dead_letter_with_clock(&ConsumerAccess::Trusted, &settlement(&ns, &next), || {
            time(at + 900)
        })
        .unwrap();
    let waiting = store
        .receive_batch_with_clock(&ConsumerAccess::Trusted, &ns, &queue, 1, || time(at + 1000))
        .unwrap();
    assert_eq!(waiting.next_wakeup_at_unix_ms, Some(at as i64 + 5000));
    assert_eq!(
        counts(&store, at as i64 + 5000).oldest_ready_age_ms,
        Some(0)
    );
}

fn ordered_pair(
    store: &mut SqliteMessageStore,
    ns: &EntityName,
    subscriber: Option<&str>,
) -> (PublishTarget, DeliveryTarget) {
    let Some(name) = subscriber else {
        return create_queue(store, ns, "jobs");
    };
    let topic: EntityName = "jobs".parse().unwrap();
    let target = PublishTarget::Topic(topic.clone());
    store
        .create_entity(&EntityKey::new(ns.clone(), target.clone()))
        .unwrap();
    store
        .create_subscription(&subscription(ns.as_str(), "jobs", name, &["work.*"]))
        .unwrap();
    (
        target,
        DeliveryTarget::Subscription {
            topic,
            subscription: name.parse().unwrap(),
        },
    )
}

#[test]
fn empty_receive_seeks_past_blocked_followers() {
    assert_indexed_receive(None);
    assert_indexed_receive(Some("audit"));
}

fn assert_indexed_receive(subscriber: Option<&str>) {
    let dir = tempfile::tempdir().unwrap();
    let mut store = SqliteMessageStore::open(&dir.path().join("spool.db")).unwrap();
    let ns = "demo".parse().unwrap();
    store.create_namespace(&ns).unwrap();
    let (target, destination) = ordered_pair(&mut store, &ns, subscriber);
    let head = keyed(&target, b"head").with_schedule(60_000);
    let next = keyed(&target, b"next").with_ttl(MessageTtl::try_from(120_000).unwrap());
    let tx = store.connection.transaction().unwrap();
    for msg in std::iter::once(&head).chain(std::iter::repeat_n(&next, 1_000)) {
        let inserted = insert_message_at(&tx, &ns, msg, time(1_000)).unwrap();
        insert_deliveries(&tx, &ns, &inserted, std::slice::from_ref(&destination)).unwrap();
    }
    tx.commit().unwrap();
    // Interrupt a linear scan. The indexed seeks finish well below this
    // SQLite instruction budget, independent of wall-clock speed.
    store
        .connection
        .progress_handler(2_000, Some(|| true))
        .unwrap();
    let batch = store
        .receive_batch_with_clock(&ConsumerAccess::Trusted, &ns, &destination, 16, || {
            time(2_000)
        })
        .unwrap();
    assert!(batch.deliveries.is_empty());
    assert_eq!(batch.next_wakeup_at_unix_ms, Some(60_000));
}

#[test]
fn scheduled_head_survives_restart_retry_and_stale_settlement() {
    assert_head_lifecycle(None);
    assert_head_lifecycle(Some("audit"));
}

fn assert_head_lifecycle(subscriber: Option<&str>) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("spool.db");
    let mut store = SqliteMessageStore::open(&path).unwrap();
    let ns = "demo".parse().unwrap();
    store.create_namespace(&ns).unwrap();
    let (target, destination) = ordered_pair(&mut store, &ns, subscriber);
    if subscriber.is_some() {
        store
            .create_subscription(&subscription("demo", "jobs", "billing", &["work.*"]))
            .unwrap();
    }
    let start = future();
    let first = created(
        store
            .publish(&ns, keyed(&target, b"one").with_schedule(start as i64))
            .unwrap(),
    );
    let second = created(store.publish(&ns, keyed(&target, b"two")).unwrap());
    let early = store
        .receive_batch_with_clock(&ConsumerAccess::Trusted, &ns, &destination, 10, || {
            time(start - 1)
        })
        .unwrap();
    assert!(early.deliveries.is_empty());
    assert_eq!(early.next_wakeup_at_unix_ms, Some(start as i64));
    let lease = receive_at(&mut store, &ns, &destination, start);
    assert_eq!(lease.message().id(), first.message_id());
    let stale = settlement(&ns, &lease);
    store
        .abandon_with_clock(&ConsumerAccess::Trusted, &stale, || time(start))
        .unwrap();
    drop(store);

    let mut store = SqliteMessageStore::open(&path).unwrap();
    assert!(
        store
            .receive_with_clock(&ns, &destination, || time(start + 999))
            .unwrap()
            .is_none()
    );
    let retry = receive_at(&mut store, &ns, &destination, start + 1000);
    assert_eq!(retry.message().id(), first.message_id());
    assert!(matches!(
        store.complete_with_clock(&ConsumerAccess::Trusted, &stale, || time(start + 1001)),
        Err(StoreError::LeaseLost)
    ));
    assert!(
        store
            .receive_with_clock(&ns, &destination, || time(start + 1002))
            .unwrap()
            .is_none()
    );
    store
        .dead_letter_with_clock(&ConsumerAccess::Trusted, &settlement(&ns, &retry), || {
            time(start + 1003)
        })
        .unwrap();
    store
        .redrive(
            &[delivery_id_to_sql(retry.id()).unwrap()],
            false,
            "operator",
            None,
        )
        .unwrap();
    let next = receive_at(&mut store, &ns, &destination, start + 1004);
    assert_eq!(next.message().id(), second.message_id());
    assert!(
        store
            .receive_with_clock(&ns, &destination, || time(start + 1005))
            .unwrap()
            .is_none()
    );
    store
        .complete_with_clock(&ConsumerAccess::Trusted, &settlement(&ns, &next), || {
            time(start + 1006)
        })
        .unwrap();
    let copy = receive_at(&mut store, &ns, &destination, start + 1007);
    assert_ne!(copy.message().id(), first.message_id());
    assert_eq!(copy.message().message().ordering_key(), Some("x"));
    if subscriber.is_some() {
        // Only the rejected subscription gets the redrive. Its sibling still
        // has the original head, followed by the second publication.
        let billing = DeliveryTarget::Subscription {
            topic: "jobs".parse().unwrap(),
            subscription: "billing".parse().unwrap(),
        };
        for receipt in [first, second] {
            let item = receive_at(&mut store, &ns, &billing, start + 1008);
            assert_eq!(item.message().id(), receipt.message_id());
            store
                .complete_with_clock(&ConsumerAccess::Trusted, &settlement(&ns, &item), || {
                    time(start + 1008)
                })
                .unwrap();
        }
        assert!(
            store
                .receive_with_clock(&ns, &billing, || time(start + 1009))
                .unwrap()
                .is_none()
        );
    }
}

#[test]
fn follower_expiry_does_not_unlock_the_key_but_head_expiry_does() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = SqliteMessageStore::open(&dir.path().join("spool.db")).unwrap();
    let ns = "demo".parse().unwrap();
    store.create_namespace(&ns).unwrap();
    let (target, queue) = create_queue(&mut store, &ns, "jobs");
    let start = future();
    store
        .publish(
            &ns,
            keyed(&target, b"one")
                .with_schedule(start as i64)
                .with_ttl(MessageTtl::try_from(1000).unwrap()),
        )
        .unwrap();
    store
        .publish(
            &ns,
            keyed(&target, b"two").with_ttl(MessageTtl::try_from(1000).unwrap()),
        )
        .unwrap();
    let third = created(store.publish(&ns, keyed(&target, b"three")).unwrap());
    assert!(
        store
            .receive_with_clock(&ns, &queue, || time(start - 1))
            .unwrap()
            .is_none()
    );
    let head = receive_at(&mut store, &ns, &queue, start);
    assert_eq!(head.message().message().payload().as_ref(), b"one");
    assert!(
        store
            .receive_with_clock(&ns, &queue, || time(start + 999))
            .unwrap()
            .is_none()
    );
    assert_eq!(
        receive_at(&mut store, &ns, &queue, start + 1000)
            .message()
            .id(),
        third.message_id()
    );
}

#[test]
fn keys_do_not_cross_namespaces_or_queues() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = SqliteMessageStore::open(&dir.path().join("spool.db")).unwrap();
    for scope in ["demo", "other"] {
        let ns = scope.parse().unwrap();
        store.create_namespace(&ns).unwrap();
        for name in ["jobs", "work"] {
            let (target, queue) = create_queue(&mut store, &ns, name);
            let first = created(store.publish(&ns, keyed(&target, b"head")).unwrap());
            store.publish(&ns, keyed(&target, b"next")).unwrap();
            assert_eq!(
                store.receive(&ns, &queue).unwrap().unwrap().message().id(),
                first.message_id()
            );
            assert!(store.receive(&ns, &queue).unwrap().is_none());
        }
    }
}

#[test]
fn expired_lease_retries_the_head_before_its_successor() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = SqliteMessageStore::open(&dir.path().join("spool.db")).unwrap();
    let ns = "demo".parse().unwrap();
    store.create_namespace(&ns).unwrap();
    let (target, queue) = create_queue(&mut store, &ns, "jobs");
    let first = created(store.publish(&ns, keyed(&target, b"head")).unwrap());
    let second = created(store.publish(&ns, keyed(&target, b"next")).unwrap());
    let start = future();
    let old = receive_at(&mut store, &ns, &queue, start);
    assert!(
        store
            .receive_with_clock(&ns, &queue, || time(start + 30_000))
            .unwrap()
            .is_none()
    );
    let retry = receive_at(&mut store, &ns, &queue, start + 31_000);
    assert_eq!(retry.message().id(), first.message_id());
    assert!(matches!(
        store.complete_with_clock(&ConsumerAccess::Trusted, &settlement(&ns, &old), || time(
            start + 31_001
        )),
        Err(StoreError::LeaseLost)
    ));
    assert!(
        store
            .receive_with_clock(&ns, &queue, || time(start + 31_002))
            .unwrap()
            .is_none()
    );
    store
        .complete_batch_with_clock(
            &ConsumerAccess::Trusted,
            &ns,
            &[settlement(&ns, &retry)],
            || time(start + 31_003),
        )
        .unwrap();
    assert_eq!(
        receive_at(&mut store, &ns, &queue, start + 31_004)
            .message()
            .id(),
        second.message_id()
    );
}

#[test]
fn migration_025_keeps_existing_queue_and_subscription_work_independent() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("spool.db");
    let db = crate::broker::store::tests::database_at_version(&path, 24);
    db.execute_batch(
        "INSERT INTO namespaces(name) VALUES ('demo');
         INSERT INTO queues(namespace,name) VALUES ('demo','jobs');
         INSERT INTO topics(namespace,name) VALUES ('demo','jobs');
         INSERT INTO subscriptions VALUES ('demo','jobs','audit');
         INSERT INTO messages(namespace,target_kind,target_name,subject,content_type,payload,headers_json,accepted_at_unix_ms)
         VALUES ('demo','queue','jobs','job','text/plain',X'00','[]',1),
                ('demo','queue','jobs','job','text/plain',X'00','[]',1),
                ('demo','topic','jobs','job','text/plain',X'00','[]',1),
                ('demo','topic','jobs','job','text/plain',X'00','[]',1);
         INSERT INTO deliveries(namespace,message_id,target_kind,target_name,subscription_name,available_at_unix_ms)
         SELECT namespace,id,target_kind,target_name,CASE WHEN target_kind='topic' THEN 'audit' END,
                accepted_at_unix_ms FROM messages;"
    ).unwrap();
    drop(db);
    let mut store = SqliteMessageStore::open(&path).unwrap();
    let ns = "demo".parse().unwrap();
    for target in [
        DeliveryTarget::Queue("jobs".parse().unwrap()),
        DeliveryTarget::Subscription {
            topic: "jobs".parse().unwrap(),
            subscription: "audit".parse().unwrap(),
        },
    ] {
        let batch = store
            .receive_batch_with_clock(&ConsumerAccess::Trusted, &ns, &target, 10, || time(5000))
            .unwrap();
        assert_eq!(batch.deliveries.len(), 2);
        assert!(
            batch
                .deliveries
                .iter()
                .all(|d| d.message().message().ordering_key().is_none())
        );
    }
}
