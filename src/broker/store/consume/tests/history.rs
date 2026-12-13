use super::*;
use crate::broker::store::history::{Lookup, read};

fn inspect(store: &mut SqliteMessageStore, id: i64) -> serde_json::Value {
    serde_json::json!(
        read(&mut store.connection, "demo", Lookup::Delivery(id))
            .unwrap()
            .unwrap()
    )["deliveries"][0]
        .take()
}

#[test]
fn history_distinguishes_abandon_from_expiry_and_survives_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.db");
    let mut store = SqliteMessageStore::open(&path).unwrap();
    let ns = "demo".parse().unwrap();
    store.create_namespace(&ns).unwrap();
    let (target, queue) = create_queue(&mut store, &ns, "jobs");
    publish_queue_at(&mut store, &ns, &target, b"job", 100);
    let access = ConsumerAccess::Trusted;
    let first = store
        .receive_with_clock(&ns, &queue, || time(100))
        .unwrap()
        .unwrap();
    let lease = LeaseSettlement::new(ns.clone(), first.id(), first.lease().token());
    store
        .renew_with_clock(&access, &lease, || time(200))
        .unwrap();
    store
        .abandon_with_clock(&access, &lease, || time(300))
        .unwrap();
    store
        .receive_with_clock(&ns, &queue, || time(1300))
        .unwrap()
        .unwrap();
    drop(store);
    let mut store = SqliteMessageStore::open(&path).unwrap();
    let last = store
        .receive_with_clock(&ns, &queue, || time(40000))
        .unwrap()
        .unwrap();
    let ack = LeaseSettlement::new(ns.clone(), last.id(), last.lease().token());
    store
        .complete_with_clock(&access, &ack, || time(40100))
        .unwrap();
    let delivery = inspect(&mut store, 1);
    let attempts = delivery["attempts"].as_array().unwrap();
    assert_eq!(delivery["partial"], false);
    assert_eq!(attempts.len(), 3);
    assert_eq!(attempts[0]["outcome"], "completed");
    assert_eq!(attempts[0]["finishedAtMs"], 40100);
    assert_eq!(attempts[1]["failure"], "lease_expired");
    assert_eq!(attempts[1]["finishedAtMs"], 31300);
    assert_eq!(attempts[1]["retryDelayMs"], 2000);
    assert_eq!(attempts[2]["renewals"], 1);
    assert_eq!(attempts[2]["leaseExpiresAtMs"], 30200);
    assert_eq!(attempts[2]["failure"], "abandoned");
    assert_eq!(attempts[2]["retryDelayMs"], 1000);
    assert!(
        !delivery
            .to_string()
            .contains(&last.lease().token().to_wire_string())
    );
    assert!(
        read(&mut store.connection, "other", Lookup::Delivery(1))
            .unwrap()
            .is_none()
    );

    let options = |token: Option<String>| crate::broker::store::retention::PruneOptions {
        completed_before_unix_ms: 40100,
        after_message_id: 0,
        scan_limit: 1,
        dry_run: token.is_none(),
        preview_token: token,
    };
    let preview = serde_json::to_value(store.prune(&ns, options(None)).unwrap()).unwrap();
    store
        .prune(
            &ns,
            options(Some(preview["previewToken"].as_str().unwrap().into())),
        )
        .unwrap();
    assert_eq!(
        store
            .connection
            .query_row("SELECT count(*) FROM delivery_attempts", [], |row| row
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
}

#[cfg(all(unix, feature = "amqp"))]
#[test]
fn history_aggregates_repeated_releases_and_rolls_back_rejected_reservation() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = SqliteMessageStore::open(&dir.path().join("store.db")).unwrap();
    let ns = "demo".parse().unwrap();
    store.create_namespace(&ns).unwrap();
    let (target, queue) = create_queue(&mut store, &ns, "jobs");
    store.set_test_retry(
        &ns,
        &queue,
        crate::broker::retry::RetryPolicy::new(1000, 10, 1000, 1).unwrap(),
    );
    publish_queue_at(&mut store, &ns, &target, b"job", 100);
    let access = ConsumerAccess::Trusted;
    let transport = (&access, Transport::Amqp);
    assert!(
        store
            .receive_batch_checked(
                transport,
                &ns,
                &queue,
                1,
                || time(100),
                |_| Err::<(), _>(StoreError::DeliveryTooLarge)
            )
            .is_err()
    );
    assert_eq!(inspect(&mut store, 1)["attempts"], serde_json::json!([]));
    for at in [100, 200, 300] {
        let delivery = store
            .receive_batch_checked(transport, &ns, &queue, 1, || time(at), Ok)
            .unwrap()
            .deliveries
            .pop()
            .unwrap();
        let lease = LeaseSettlement::new(ns.clone(), delivery.id(), delivery.lease().token());
        store
            .release_with_clock(&access, &lease, || time(at + 1))
            .unwrap();
    }
    let released = inspect(&mut store, 1);
    assert_eq!(released["attempts"][0]["outcome"], "released");
    assert_eq!(released["attempts"][0]["transport"], "amqp");
    let d = store
        .receive_with_clock(&ns, &queue, || time(400))
        .unwrap()
        .unwrap();
    store
        .complete_with_clock(
            &access,
            &LeaseSettlement::new(ns, d.id(), d.lease().token()),
            || time(450),
        )
        .unwrap();
    let row = inspect(&mut store, 1);
    assert_eq!(row["attempts"].as_array().unwrap().len(), 1);
    let a = &row["attempts"][0];
    assert_eq!(a["attempt"], 1);
    assert_eq!(a["transport"], "http");
    assert_eq!(a["outcome"], "completed");
    assert_eq!(a["startedAtMs"], 400);
    assert_eq!(a["releases"], 3);
    assert_eq!(a["lastReleaseMs"], 301);
}

#[test]
fn history_ttl_redrive_and_transaction_rollback() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = SqliteMessageStore::open(&dir.path().join("store.db")).unwrap();
    let ns = "demo".parse().unwrap();
    store.create_namespace(&ns).unwrap();
    let (target, queue) = create_queue(&mut store, &ns, "jobs");
    for _ in 0..2 {
        retry::publish_ttl_at(&mut store, &ns, &target, b"job", 100, 1000);
    }
    store.connection.execute_batch("
        CREATE TEMP TRIGGER fail_history BEFORE INSERT ON delivery_attempts BEGIN SELECT RAISE(ABORT,'history'); END;").unwrap();
    assert!(store.receive_with_clock(&ns, &queue, || time(100)).is_err());
    assert_eq!(inspect(&mut store, 1)["attemptCount"], 0);
    store
        .connection
        .execute_batch("DROP TRIGGER fail_history")
        .unwrap();
    store
        .receive_with_clock(&ns, &queue, || time(100))
        .unwrap()
        .unwrap();
    assert!(
        store
            .receive_with_clock(&ns, &queue, || time(61_000))
            .unwrap()
            .is_none()
    );
    let first = inspect(&mut store, 1);
    assert_eq!(first["attempts"][0]["failure"], "ttl_expired");
    assert_eq!(first["attempts"][0]["finishedAtMs"], 1100);
    assert_eq!(first["deadLetteredAtMs"], 61_000);
    let second = inspect(&mut store, 2);
    assert_eq!(second["deadLetterReason"], "ttl_expired");
    assert_eq!(second["attempts"], serde_json::json!([]));
    store.redrive(&[1], true, "test", None).unwrap();
    assert_eq!(inspect(&mut store, 1)["redrivenTo"]["deliveryId"], "3");
    let copy = inspect(&mut store, 3);
    assert_eq!(copy["redrivenFrom"]["deliveryId"], "1");
    assert_eq!(copy["attempts"], serde_json::json!([]));
}

#[test]
fn history_pages_topic_deliveries_in_isolation() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = SqliteMessageStore::open(&dir.path().join("store.db")).unwrap();
    let ns: EntityName = "demo".parse().unwrap();
    store.create_namespace(&ns).unwrap();
    let target = PublishTarget::Topic("work".parse().unwrap());
    store
        .create_entity(&EntityKey::new(ns.clone(), target.clone()))
        .unwrap();
    for i in 0..11 {
        store
            .create_subscription(&subscription(
                "demo",
                "work",
                &format!("worker{i}"),
                &["work.*"],
            ))
            .unwrap();
    }
    store
        .publish(&ns, message(target, Bytes::from_static(b"job")))
        .unwrap();
    let sub = DeliveryTarget::Subscription {
        topic: "work".parse().unwrap(),
        subscription: "worker1".parse().unwrap(),
    };
    let d = store.receive(&ns, &sub).unwrap().unwrap();
    let first = serde_json::json!(
        read(
            &mut store.connection,
            "demo",
            Lookup::Message {
                id: 1,
                before: None,
            },
        )
        .unwrap()
        .unwrap()
    );
    assert_eq!(first["deliveries"].as_array().unwrap().len(), 10);
    assert_eq!(first["nextBefore"], "2");
    let second = serde_json::json!(
        read(
            &mut store.connection,
            "demo",
            Lookup::Message {
                id: 1,
                before: Some(2),
            },
        )
        .unwrap()
        .unwrap()
    );
    assert_eq!(second["deliveries"][0]["deliveryId"], "1");
    assert!(second["nextBefore"].is_null());
    let reserved_id = d.id().as_u64().to_string();
    for page in [first, second] {
        for entry in page["deliveries"].as_array().unwrap() {
            assert_eq!(
                entry["attempts"].as_array().unwrap().len(),
                usize::from(entry["deliveryId"] == reserved_id)
            );
        }
    }

    // A full page of ten attempts per subscription still fits the control socket.
    store
        .connection
        .execute_batch(
            "
        UPDATE deliveries SET retry_max_attempts=10;
        WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<10)
        INSERT OR REPLACE INTO delivery_attempts
        SELECT id,i,9000000000000000000,printf('%064d',0),'webhook',9000000000000000000,
          9000000000000000000,9000000000000000000,9000000000000000000,9000000000000000000,
          'dead_lettered','lease_expired',86400000 FROM deliveries,n;
    ",
        )
        .unwrap();
    let page = serde_json::json!(
        read(
            &mut store.connection,
            "demo",
            Lookup::Message {
                id: 1,
                before: None,
            },
        )
        .unwrap()
        .unwrap()
    );
    assert_eq!(
        page["deliveries"][0]["attempts"].as_array().unwrap().len(),
        10
    );
    let response = serde_json::json!({"result":"history","page":page});
    assert!(serde_json::to_vec(&response).unwrap().len() < 64 * 1024);
}

#[test]
fn consumer_rejection_ends_only_the_current_attempt_and_survives_redrive() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.db");
    let mut store = SqliteMessageStore::open(&path).unwrap();
    let ns = "demo".parse().unwrap();
    store.create_namespace(&ns).unwrap();
    let (target, queue) = create_queue(&mut store, &ns, "jobs");
    publish_queue_at(&mut store, &ns, &target, b"job", 100);
    let access = ConsumerAccess::Trusted;
    let first = store
        .receive_with_clock(&ns, &queue, || time(100))
        .unwrap()
        .unwrap();
    let lease = LeaseSettlement::new(ns.clone(), first.id(), first.lease().token());
    store
        .abandon_with_clock(&access, &lease, || time(200))
        .unwrap();
    let second = store
        .receive_with_clock(&ns, &queue, || time(1200))
        .unwrap()
        .unwrap();
    let current = LeaseSettlement::new(ns.clone(), second.id(), second.lease().token());
    assert!(matches!(
        store.dead_letter_with_clock(&access, &lease, || time(1250)),
        Err(StoreError::LeaseLost)
    ));
    store
        .dead_letter_with_clock(&access, &current, || time(1300))
        .unwrap();
    assert!(matches!(
        store.complete_with_clock(&access, &current, || time(1301)),
        Err(StoreError::LeaseLost)
    ));
    drop(store);

    let mut store = SqliteMessageStore::open(&path).unwrap();
    assert!(store.receive(&ns, &queue).unwrap().is_none());
    let row = inspect(&mut store, 1);
    assert_eq!(row["deadLetterReason"], "consumer_rejected");
    assert_eq!(row["deadLetteredAtMs"], 1300);
    assert_eq!(row["attemptCount"], 2);
    let attempts = row["attempts"].as_array().unwrap();
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[0]["outcome"], "dead_lettered");
    assert_eq!(attempts[0]["failure"], "consumer_rejected");
    assert_eq!(attempts[0]["finishedAtMs"], 1300);
    assert!(attempts[0]["retryDelayMs"].is_null());
    assert_eq!(attempts[1]["failure"], "abandoned");
    assert_eq!(attempts[1]["retryDelayMs"], 1000);

    store.redrive(&[1], true, "operator", None).unwrap();
    assert!(store.list_dead_letters(&ns, &queue, 10).unwrap().is_empty());
    let copy = store.receive(&ns, &queue).unwrap().unwrap();
    assert_ne!(copy.id(), first.id());
    assert_eq!(inspect(&mut store, 2)["attemptCount"], 1);
    assert_eq!(inspect(&mut store, 1)["redrivenTo"]["deliveryId"], "2");
}
