use std::time::{Duration, UNIX_EPOCH};

use crate::broker::{
    delivery::{LeaseSettlement, LeasedDelivery},
    message::{MessageTtl, PublishTarget},
    resource::EntityKey,
    security::authorization::ConsumerAccess,
    store::{
        ReceiveBatchResult, insert_message_at,
        publish::insert_deliveries,
        tests::{message_with_key, subscription},
    },
};

use super::*;

fn time(ms: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_millis(ms)
}

fn queue(store: &mut SqliteMessageStore) -> (EntityName, DeliveryTarget) {
    let ns: EntityName = "demo".parse().unwrap();
    let name: EntityName = "jobs".parse().unwrap();
    store.create_namespace(&ns).unwrap();
    store
        .create_entity(&EntityKey::new(
            ns.clone(),
            PublishTarget::Queue(name.clone()),
        ))
        .unwrap();
    (ns, DeliveryTarget::Queue(name))
}

fn set(
    store: &mut SqliteMessageStore,
    ns: &EntityName,
    target: &DeliveryTarget,
    paused: bool,
    at: u64,
) -> (DeliveryState, bool) {
    store
        .set_delivery_state_with_clock(
            ns,
            target,
            paused,
            &Audit {
                actor: "test".into(),
                target: "test-target".into(),
                action: if paused {
                    "delivery.pause"
                } else {
                    "delivery.resume"
                },
            },
            || time(at),
        )
        .unwrap()
}

fn source(target: &DeliveryTarget) -> PublishTarget {
    match target {
        DeliveryTarget::Queue(name) => PublishTarget::Queue(name.clone()),
        DeliveryTarget::Subscription { topic, .. } => PublishTarget::Topic(topic.clone()),
    }
}

fn seed(
    store: &mut SqliteMessageStore,
    ns: &EntityName,
    targets: &[DeliveryTarget],
    accepted: u64,
    scheduled: Option<i64>,
    ttl: Option<u64>,
) -> crate::broker::message::MessageId {
    let target = source(&targets[0]);
    let mut message = message_with_key(target, bytes::Bytes::from_static(b"test"), None);
    if let Some(at) = scheduled {
        message = message.with_schedule(at);
    }
    if let Some(ttl) = ttl {
        message = message.with_ttl(MessageTtl::try_from(ttl).unwrap());
    }
    let tx = store.connection.transaction().unwrap();
    let inserted = insert_message_at(&tx, ns, &message, time(accepted)).unwrap();
    insert_deliveries(&tx, ns, &inserted, targets).unwrap();
    tx.commit().unwrap();
    inserted.id
}

fn receive(
    store: &mut SqliteMessageStore,
    ns: &EntityName,
    target: &DeliveryTarget,
    at: u64,
) -> ReceiveBatchResult {
    store
        .receive_batch_with_clock(&ConsumerAccess::Trusted, ns, target, 8, || time(at))
        .unwrap()
}

fn settlement(delivery: &LeasedDelivery) -> LeaseSettlement {
    LeaseSettlement::new(
        delivery.namespace().clone(),
        delivery.id(),
        delivery.lease().token(),
    )
}

fn subscriptions(store: &mut SqliteMessageStore, ns: &EntityName) -> [DeliveryTarget; 2] {
    let topic: EntityName = "events".parse().unwrap();
    store
        .create_entity(&EntityKey::new(
            ns.clone(),
            PublishTarget::Topic(topic.clone()),
        ))
        .unwrap();
    ["audit", "worker"].map(|name| {
        store
            .create_subscription(&subscription(ns.as_str(), topic.as_str(), name, &["*"]))
            .unwrap();
        DeliveryTarget::Subscription {
            topic: topic.clone(),
            subscription: name.parse().unwrap(),
        }
    })
}

#[test]
fn ordered_successor_uses_active_time_for_promotion_and_retry_expiry() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = SqliteMessageStore::open(&dir.path().join("spool.db")).unwrap();
    let (ns, queue) = queue(&mut store);
    let subscriptions = subscriptions(&mut store, &ns);
    assert_ordered_promotion(&mut store, &ns, &[queue]);
    assert_ordered_promotion(&mut store, &ns, &subscriptions);
}

fn assert_ordered_promotion(
    store: &mut SqliteMessageStore,
    ns: &EntityName,
    targets: &[DeliveryTarget],
) {
    let target = &targets[0];
    let message = message_with_key(source(target), bytes::Bytes::from_static(b"job"), None)
        .with_ordering_key("x".into())
        .unwrap();
    let expiring = message
        .clone()
        .with_ttl(MessageTtl::try_from(1000).unwrap());
    let tx = store.connection.transaction().unwrap();
    for msg in [&expiring, &message, &message] {
        let inserted = insert_message_at(&tx, ns, msg, time(1000)).unwrap();
        insert_deliveries(&tx, ns, &inserted, targets).unwrap();
    }
    tx.commit().unwrap();
    let head = receive(store, ns, target, 1000).deliveries.pop().unwrap();
    store
        .abandon_with_clock(&ConsumerAccess::Trusted, &settlement(&head), || time(1500))
        .unwrap();
    // The retry would start at 2500, but its TTL expires at 2000.
    assert_eq!(
        receive(store, ns, target, 1599).next_wakeup_at_unix_ms,
        Some(2000)
    );
    set(store, ns, target, true, 1600);
    assert_eq!(
        receive(store, ns, target, 6500).next_wakeup_at_unix_ms,
        None
    );
    set(store, ns, target, false, 6600);
    assert_eq!(
        receive(store, ns, target, 6999).next_wakeup_at_unix_ms,
        Some(7000)
    );
    let mut due = receive(store, ns, target, 7000);
    assert_eq!(due.deliveries.len(), 1);
    let second = due.deliveries.pop().unwrap();
    assert_eq!(
        second.message().id().as_u64(),
        head.message().id().as_u64() + 1
    );
    set(store, ns, target, true, 7100);
    if let Some(sibling) = targets.get(1) {
        // A more recent pause on the sibling must not change this target's clock.
        set(store, ns, sibling, true, 7150);
    }
    store
        .complete_with_clock(&ConsumerAccess::Trusted, &settlement(&second), || {
            time(7200)
        })
        .unwrap();
    set(store, ns, target, false, 8100);
    let clock = target_clock(&store.connection, ns, target, 8200).unwrap();
    let (kind, name, sub) = delivery_target_params(target);
    let stats = super::super::projection::target_counts(
        &store.connection,
        ns.as_str(),
        kind,
        name,
        sub,
        clock,
    )
    .unwrap();
    assert_eq!(stats.counts.oldest_ready_age_ms, Some(100));
}

#[test]
fn pause_preserves_schedule_and_ttl_per_subscription_across_restart() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("spool.db");
    let mut store = SqliteMessageStore::open(&db).unwrap();
    let (ns, _) = queue(&mut store);
    let targets = subscriptions(&mut store, &ns);
    let existing = seed(&mut store, &ns, &targets, 1000, Some(5000), Some(2000));
    assert!(set(&mut store, &ns, &targets[0], true, 2000).1);
    assert!(!set(&mut store, &ns, &targets[0], true, 2500).1);
    let later = seed(&mut store, &ns, &targets, 3000, Some(8000), Some(2000));
    assert_eq!(
        receive(&mut store, &ns, &targets[1], 5000).deliveries[0]
            .message()
            .id(),
        existing
    );
    assert_eq!(
        receive(&mut store, &ns, &targets[1], 8000).deliveries[0]
            .message()
            .id(),
        later
    );
    drop(store);

    let mut store = SqliteMessageStore::open(&db).unwrap();
    assert_eq!(
        store
            .delivery_state(&ns, &targets[0])
            .unwrap()
            .paused_since_ms,
        Some(2000)
    );
    let paused = receive(&mut store, &ns, &targets[0], 10_000);
    assert!(paused.deliveries.is_empty());
    assert_eq!(paused.next_wakeup_at_unix_ms, None);
    assert!(set(&mut store, &ns, &targets[0], false, 10_000).1);
    assert!(!set(&mut store, &ns, &targets[0], false, 11_000).1);

    let scheduled = receive(&mut store, &ns, &targets[0], 12_999);
    assert!(scheduled.deliveries.is_empty());
    assert_eq!(scheduled.next_wakeup_at_unix_ms, Some(13_000));
    let delivered = receive(&mut store, &ns, &targets[0], 13_000)
        .deliveries
        .pop()
        .unwrap();
    assert_eq!(delivered.message().id(), existing);
    assert_eq!(delivered.lease().expires_at(), time(15_000));
    store
        .complete_with_clock(&ConsumerAccess::Trusted, &settlement(&delivered), || {
            time(13_001)
        })
        .unwrap();
    assert!(
        receive(&mut store, &ns, &targets[0], 14_999)
            .deliveries
            .is_empty()
    );
    let delivered = receive(&mut store, &ns, &targets[0], 15_000)
        .deliveries
        .pop()
        .unwrap();
    assert_eq!(delivered.message().id(), later);
    assert_eq!(delivered.lease().expires_at(), time(17_000));
    assert_eq!(
        delivered.message().message().scheduled_at_unix_ms(),
        Some(8000)
    );
    let audit: i64 = store.connection.query_row(
        "SELECT count(*) FROM admin_audit WHERE action IN ('delivery.pause', 'delivery.resume')",
        [], |row| row.get(0),
    ).unwrap();
    assert_eq!(audit, 2);
}

#[test]
fn retries_use_actual_failure_time_including_leases_expired_during_pause() {
    for (pause_at, delay, recovery_ready) in [
        (31_500, 1000, 60_500),
        (10_000, 1000, 61_000),
        (10_000, 5000, 65_000),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let mut store = SqliteMessageStore::open(&dir.path().join("spool.db")).unwrap();
        let (ns, target) = queue(&mut store);
        store.set_test_retry(
            &ns,
            &target,
            crate::broker::retry::RetryPolicy::new(delay, 20, 8000, 5).unwrap(),
        );
        let id = seed(
            &mut store,
            &ns,
            std::slice::from_ref(&target),
            1000,
            None,
            None,
        );
        let first = receive(&mut store, &ns, &target, 1000)
            .deliveries
            .pop()
            .unwrap();
        assert_eq!(first.lease().expires_at(), time(31_000));
        set(&mut store, &ns, &target, true, pause_at);
        set(&mut store, &ns, &target, false, 60_000);

        // Recover lazily after resume. Time before the pause counts only when the
        // lease was already expired then.
        let result = receive(&mut store, &ns, &target, 60_000);
        assert!(result.deliveries.is_empty());
        assert_eq!(result.next_wakeup_at_unix_ms, Some(recovery_ready as i64));
        let next = receive(&mut store, &ns, &target, recovery_ready)
            .deliveries
            .pop()
            .unwrap();
        assert_eq!(next.message().id(), id);
        assert_eq!(next.attempt_count().get(), 2);
        assert!(matches!(
            store.complete_with_clock(&ConsumerAccess::Trusted, &settlement(&first), || time(
                recovery_ready
            )),
            Err(StoreError::LeaseLost)
        ));
    }
}

#[test]
fn pause_keeps_settlement_available_and_audit_failure_rolls_back() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = SqliteMessageStore::open(&dir.path().join("spool.db")).unwrap();
    let (ns, target) = queue(&mut store);
    for _ in 0..3 {
        seed(
            &mut store,
            &ns,
            std::slice::from_ref(&target),
            1000,
            None,
            Some(15_000),
        );
    }
    let expired = seed(
        &mut store,
        &ns,
        std::slice::from_ref(&target),
        1000,
        None,
        Some(1000),
    );
    let mut leased = receive(&mut store, &ns, &target, 1000)
        .deliveries
        .into_iter();
    let completing = leased.next().unwrap();
    let abandoning = leased.next().unwrap();
    let exhausted = leased.next().unwrap();
    store
        .connection
        .execute(
            "UPDATE deliveries SET attempt_count=5 WHERE id=?1",
            [exhausted.id().as_u64() as i64],
        )
        .unwrap();
    assert_eq!(leased.next().unwrap().message().id(), expired);
    set(&mut store, &ns, &target, true, 2000);
    let (renewed, _) = store
        .renew_with_clock(&ConsumerAccess::Trusted, &settlement(&completing), || {
            time(5000)
        })
        .unwrap();
    assert_eq!(renewed.expires_at(), time(19_000));
    store
        .complete_with_clock(&ConsumerAccess::Trusted, &settlement(&completing), || {
            time(17_000)
        })
        .unwrap();
    store
        .abandon_with_clock(&ConsumerAccess::Trusted, &settlement(&abandoning), || {
            time(5000)
        })
        .unwrap();
    store
        .abandon_with_clock(&ConsumerAccess::Trusted, &settlement(&exhausted), || {
            time(5000)
        })
        .unwrap();
    let retry: (i64,i64)=store.connection.query_row(
        "SELECT finished_at_ms,retry_delay_ms FROM delivery_attempts WHERE delivery_id=?1 AND outcome='retry'",
        [abandoning.id().as_u64() as i64],|row|Ok((row.get(0)?,row.get(1)?))).unwrap();
    assert_eq!(retry, (5000, 1000));
    let before_resume = receive(&mut store, &ns, &target, 19_000);
    assert!(before_resume.deliveries.is_empty());
    let reasons: Vec<String> = store
        .connection
        .prepare(
            "SELECT dead_letter_reason FROM deliveries WHERE state='dead_lettered' ORDER BY id",
        )
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(reasons, ["max_attempts", "ttl_expired"]);
    store
        .connection
        .execute_batch(
            "CREATE TRIGGER reject_resume BEFORE INSERT ON admin_audit
        WHEN NEW.action='delivery.resume' BEGIN SELECT RAISE(ABORT, 'test'); END;",
        )
        .unwrap();
    let audit = Audit {
        actor: "test".into(),
        action: "delivery.resume",
        target: "jobs".into(),
    };
    assert!(
        store
            .set_delivery_state_with_clock(&ns, &target, false, &audit, || time(20_000))
            .is_err()
    );
    assert!(store.delivery_state(&ns, &target).unwrap().paused);
    store
        .connection
        .execute_batch("DROP TRIGGER reject_resume;")
        .unwrap();
    set(&mut store, &ns, &target, false, 20_000);
    let waiting = receive(&mut store, &ns, &target, 20_999);
    assert!(waiting.deliveries.is_empty());
    assert_eq!(waiting.next_wakeup_at_unix_ms, Some(21_000));
    assert_eq!(
        receive(&mut store, &ns, &target, 21_000).deliveries[0].id(),
        abandoning.id()
    );
}
