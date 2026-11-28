use std::collections::HashSet;

use super::*;

#[test]
fn receive_batch_respects_limit_and_order() {
    let directory = tempfile::tempdir().unwrap();
    let mut store = SqliteMessageStore::open(&directory.path().join("spool.db")).unwrap();
    let namespace = "veyra".parse().unwrap();
    store.create_namespace(&namespace).unwrap();
    let (target, queue) = create_queue(&mut store, &namespace, "jobs");
    let ids = [95_000, 90_000, 95_000, 80_000, 100_000].map(|available_at| {
        publish_queue_at(&mut store, &namespace, &target, b"job", available_at).0
    });

    let mut tokens = HashSet::new();
    for (expected, now) in [
        (&[ids[3], ids[1], ids[0]][..], 100_000),
        (&[ids[2], ids[4]][..], 100_001),
    ] {
        let batch = store
            .receive_batch_with_clock(&ConsumerAccess::Trusted, &namespace, &queue, 3, || {
                time(now)
            })
            .unwrap();
        assert_eq!(batch.next_wakeup_at_unix_ms, None);
        assert_eq!(
            batch
                .deliveries
                .iter()
                .map(LeasedDelivery::id)
                .collect::<Vec<_>>(),
            expected
        );
        for delivery in batch.deliveries {
            let token = *delivery.lease().token().as_bytes();
            assert!(tokens.insert(token), "lease tokens must be unique");
            assert_eq!(delivery.attempt_count().get(), 1);
            assert_eq!(delivery.lease().expires_at(), time(now + 30_000));
            let persisted = delivery_state(&store.connection, delivery.id()).unwrap();
            assert_eq!(persisted.state, "leased");
            assert!(persisted.token.as_deref() == Some(token.as_slice()));
            assert_eq!(persisted.attempt_count, 1);
        }
    }

    let empty = store
        .receive_batch_with_clock(&ConsumerAccess::Trusted, &namespace, &queue, 3, || {
            time(100_001)
        })
        .unwrap();
    assert!(empty.deliveries.is_empty());
    assert_eq!(empty.next_wakeup_at_unix_ms, Some(130_000));
}

#[test]
fn receive_batch_preserves_target_isolation() {
    let directory = tempfile::tempdir().unwrap();
    let mut store = SqliteMessageStore::open(&directory.path().join("spool.db")).unwrap();
    for (namespace, audit_at, integrations_at) in [
        ("veyra", 102_000, 101_000),
        ("quantabudget", 101_500, 103_000),
    ] {
        let ns = namespace.parse().unwrap();
        store.create_namespace(&ns).unwrap();
        let (queue_target, _) = create_queue(&mut store, &ns, "work");
        publish_queue_at(&mut store, &ns, &queue_target, namespace.as_bytes(), 95_000);

        let topic = PublishTarget::Topic("work".parse().unwrap());
        store
            .create_entity(&EntityKey::new(ns.clone(), topic.clone()))
            .unwrap();
        for name in ["audit", "integrations"] {
            store
                .create_subscription(&subscription(namespace, "work", name, &["work.*"]))
                .unwrap();
        }
        let event = message(topic, Bytes::from_static(namespace.as_bytes()));
        let receipt = created(store.publish(&ns, event).unwrap());
        for (name, available_at) in [("audit", audit_at), ("integrations", integrations_at)] {
            store.connection.execute(
                "UPDATE deliveries SET available_at_unix_ms = ?1 WHERE message_id = ?2 AND subscription_name = ?3",
                params![available_at, message_id_to_sql(receipt.message_id()).unwrap(), name],
            ).unwrap();
        }
    }

    for (namespace, audit_at, integrations_at) in [
        ("veyra", 102_000, 101_000),
        ("quantabudget", 101_500, 103_000),
    ] {
        let ns = namespace.parse().unwrap();
        let queue = DeliveryTarget::Queue("work".parse().unwrap());
        let batch = store
            .receive_batch_with_clock(&ConsumerAccess::Trusted, &ns, &queue, 10, || time(100_000))
            .unwrap();
        assert_eq!(batch.deliveries.len(), 1);
        assert_eq!(batch.deliveries[0].namespace(), &ns);
        assert_eq!(batch.deliveries[0].target(), &queue);
        assert_eq!(
            batch.deliveries[0].message().message().payload().as_ref(),
            namespace.as_bytes()
        );

        for (name, wakeup_ms) in [("audit", audit_at), ("integrations", integrations_at)] {
            let target = DeliveryTarget::Subscription {
                topic: "work".parse().unwrap(),
                subscription: name.parse().unwrap(),
            };
            let batch = store
                .receive_batch_with_clock(&ConsumerAccess::Trusted, &ns, &target, 10, || {
                    time(100_000)
                })
                .unwrap();
            assert!(batch.deliveries.is_empty());
            assert_eq!(batch.next_wakeup_at_unix_ms, Some(wakeup_ms));

            let batch = store
                .receive_batch_with_clock(&ConsumerAccess::Trusted, &ns, &target, 10, || {
                    time(wakeup_ms as u64)
                })
                .unwrap();
            assert_eq!(batch.deliveries.len(), 1);
            assert_eq!(batch.deliveries[0].target(), &target);
            assert_eq!(batch.deliveries[0].namespace(), &ns);
            assert_eq!(
                batch.deliveries[0].message().message().payload().as_ref(),
                namespace.as_bytes()
            );
        }
    }
}

#[test]
fn receive_batch_rolls_back_all_reservations_on_failure() {
    let directory = tempfile::tempdir().unwrap();
    let mut store = SqliteMessageStore::open(&directory.path().join("spool.db")).unwrap();
    let namespace = "veyra".parse().unwrap();
    store.create_namespace(&namespace).unwrap();
    let (target, queue) = create_queue(&mut store, &namespace, "jobs");
    let (expired, _, _) = publish_queue_at(&mut store, &namespace, &target, b"leased", 90_000);
    assert_eq!(
        receive_at(&mut store, &namespace, &queue, 100_000).id(),
        expired
    );
    let (valid, _, _) = publish_queue_at(&mut store, &namespace, &target, b"valid", 120_000);
    let (invalid, invalid_message, original) =
        publish_queue_at(&mut store, &namespace, &target, b"invalid", 135_000);
    let sql_id = message_id_to_sql(invalid_message).unwrap();
    let update_subject = "UPDATE messages SET subject = ?1 WHERE id = ?2";
    store
        .connection
        .execute(update_subject, params!["work..invalid", sql_id])
        .unwrap();
    let snapshot = |connection: &Connection| {
        [valid, expired, invalid].map(|id| delivery_state(connection, id).unwrap())
    };
    let previous = snapshot(&store.connection);
    assert!(matches!(
        store.receive_batch_with_clock(&ConsumerAccess::Trusted, &namespace, &queue, 3, || time(
            140_000
        )),
        Err(StoreError::InvalidStoredData {
            field: "subject",
            ..
        })
    ));
    assert!(snapshot(&store.connection) == previous);

    store
        .connection
        .execute(update_subject, params![original.subject().as_str(), sql_id])
        .unwrap();
    let batch = store
        .receive_batch_with_clock(&ConsumerAccess::Trusted, &namespace, &queue, 3, || {
            time(140_000)
        })
        .unwrap();
    assert_eq!(
        batch
            .deliveries
            .iter()
            .map(LeasedDelivery::id)
            .collect::<Vec<_>>(),
        [valid, expired, invalid]
    );
    assert_eq!(
        batch
            .deliveries
            .iter()
            .map(|d| d.attempt_count().get())
            .collect::<Vec<_>>(),
        [1, 2, 1]
    );
}

#[test]
fn receive_batch_rolls_back_when_a_delivery_message_is_missing() {
    let directory = tempfile::tempdir().unwrap();
    let mut store = SqliteMessageStore::open(&directory.path().join("spool.db")).unwrap();
    let namespace = "veyra".parse().unwrap();
    store.create_namespace(&namespace).unwrap();
    let (target, queue) = create_queue(&mut store, &namespace, "jobs");
    let (valid, _, _) = publish_queue_at(&mut store, &namespace, &target, b"valid", 90_000);
    let (orphaned, message_id, _) =
        publish_queue_at(&mut store, &namespace, &target, b"missing", 95_000);

    store
        .connection
        .pragma_update(None, "foreign_keys", false)
        .unwrap();
    assert_eq!(
        store
            .connection
            .execute(
                "DELETE FROM messages WHERE id = ?1",
                [message_id_to_sql(message_id).unwrap()],
            )
            .unwrap(),
        1
    );
    store
        .connection
        .pragma_update(None, "foreign_keys", true)
        .unwrap();

    assert!(matches!(
        store.receive_batch_with_clock(&ConsumerAccess::Trusted, &namespace, &queue, 2, || time(
            100_000
        )),
        Err(StoreError::InvalidStoredData {
            field: "deliveries.message_id",
            ..
        })
    ));
    assert_available(&store.connection, valid, 0);
    assert_available(&store.connection, orphaned, 0);
}
