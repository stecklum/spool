use std::collections::HashSet;

use rusqlite::{Connection, params};
use tokio::{sync::Barrier, time::interval};

use super::super::super::tests::{message_with_key, subscription};
use super::*;

const TEST_TIMEOUT: Duration = Duration::from_secs(5);
const LONG_WAIT: Duration = Duration::from_secs(20);

async fn start() -> (
    tempfile::TempDir,
    MessageStoreHandle,
    MessageStoreWorker,
    EntityName,
    PublishTarget,
    DeliveryTarget,
) {
    let directory = tempfile::tempdir().unwrap();
    let (handle, worker) = timeout(
        TEST_TIMEOUT,
        start_message_store(directory.path().join("spool.db")),
    )
    .await
    .unwrap()
    .unwrap();
    let namespace: EntityName = "veyra".parse().unwrap();
    let name: EntityName = "jobs".parse().unwrap();
    let target = PublishTarget::Queue(name.clone());
    handle.create_namespace(namespace.clone()).await.unwrap();
    handle
        .create_entity(EntityKey::new(namespace.clone(), target.clone()))
        .await
        .unwrap();
    (
        directory,
        handle,
        worker,
        namespace,
        target,
        DeliveryTarget::Queue(name),
    )
}

async fn publish(
    handle: &MessageStoreHandle,
    namespace: &EntityName,
    target: &PublishTarget,
) -> MessageId {
    let message = message_with_key(target.clone(), Bytes::from_static(b"job"), None);
    let PublishOutcome::Created(receipt) =
        handle.publish(namespace.clone(), message).await.unwrap()
    else {
        panic!("expected a new publication");
    };
    receipt.message_id()
}

async fn join(handle: MessageStoreHandle, worker: MessageStoreWorker) {
    drop(handle);
    timeout(TEST_TIMEOUT, worker.join()).await.unwrap().unwrap();
}

#[tokio::test]
async fn ordered_batch_only_wakes_subscriptions_with_a_promoted_successor() {
    let (_directory, handle, worker, ns, _, queue) = start().await;
    let topic = PublishTarget::Topic("jobs".parse().unwrap());
    handle
        .create_entity(EntityKey::new(ns.clone(), topic.clone()))
        .await
        .unwrap();
    let names = ["audit", "billing", "mail"];
    for name in names {
        handle
            .create_subscription(subscription("veyra", "jobs", name, &["work.*"]))
            .await
            .unwrap();
    }
    for _ in 0..2 {
        let item = message_with_key(topic.clone(), Bytes::from_static(b"job"), None)
            .with_ordering_key("x".into())
            .unwrap();
        handle.publish(ns.clone(), item).await.unwrap();
    }
    let targets = names.map(|name| DeliveryTarget::Subscription {
        topic: "jobs".parse().unwrap(),
        subscription: name.parse().unwrap(),
    });
    let mut leases = Vec::new();
    for target in &targets {
        let item = handle
            .receive(ns.clone(), target.clone())
            .await
            .unwrap()
            .unwrap();
        leases.push(LeaseSettlement::new(
            ns.clone(),
            item.id(),
            item.lease().token(),
        ));
    }
    let mail_lease = leases.pop().unwrap();
    {
        let [audit, billing, mail] = targets.map(|target| handle.availability.listen(&ns, &target));
        let unrelated = handle.availability.listen(&ns, &queue);
        let mut wake_audit = std::pin::pin!(audit.notified());
        let mut wake_billing = std::pin::pin!(billing.notified());
        let mut wake_mail = std::pin::pin!(mail.notified());
        let mut wake_queue = std::pin::pin!(unrelated.notified());
        handle
            .complete_batch(ConsumerAccess::Trusted, ns, leases)
            .await
            .unwrap();
        assert!(wake_audit.as_mut().enable());
        assert!(wake_billing.as_mut().enable());
        assert!(!wake_mail.as_mut().enable());
        assert!(!wake_queue.as_mut().enable());

        let mut wake_audit = std::pin::pin!(audit.notified());
        handle
            .dead_letter(ConsumerAccess::Trusted, mail_lease)
            .await
            .unwrap();
        assert!(wake_mail.as_mut().enable());
        assert!(!wake_audit.as_mut().enable());
        assert!(!wake_queue.as_mut().enable());
    }
    join(handle, worker).await;
}

#[tokio::test]
async fn ordering_only_wakes_the_promoted_queue_after_commit() {
    let (directory, handle, worker, ns, target, queue) = start().await;
    let access = ConsumerAccess::Trusted;
    let lease =
        |item: &LeasedDelivery| LeaseSettlement::new(ns.clone(), item.id(), item.lease().token());
    publish(&handle, &ns, &target).await;
    let plain = handle
        .receive(ns.clone(), queue.clone())
        .await
        .unwrap()
        .unwrap();
    for _ in 0..4 {
        let item = message_with_key(target.clone(), Bytes::from_static(b"job"), None)
            .with_ordering_key("x".into())
            .unwrap();
        handle.publish(ns.clone(), item).await.unwrap();
    }
    let first = handle
        .receive(ns.clone(), queue.clone())
        .await
        .unwrap()
        .unwrap();
    {
        let here = handle.availability.listen(&ns, &queue);
        let other = handle
            .availability
            .listen(&ns, &DeliveryTarget::Queue("elsewhere".parse().unwrap()));
        let foreign = handle
            .availability
            .listen(&"another".parse().unwrap(), &queue);
        let mut unrelated = std::pin::pin!(other.notified());
        let mut other_ns = std::pin::pin!(foreign.notified());
        let mut wake = std::pin::pin!(here.notified());

        // The first update promotes a successor, then the second fails.
        // Rolling back the batch must also discard the pending notification.
        let db = Connection::open(directory.path().join("spool.db")).unwrap();
        db.execute_batch(
            "CREATE TRIGGER reject_plain BEFORE UPDATE OF state ON deliveries
             WHEN NEW.state='completed' AND OLD.ordering_key IS NULL
             BEGIN SELECT RAISE(ABORT, 'forced completion failure'); END;",
        )
        .unwrap();
        assert!(matches!(
            handle
                .complete_batch(
                    access.clone(),
                    ns.clone(),
                    vec![lease(&first), lease(&plain)]
                )
                .await,
            Err(StoreError::Complete(_))
        ));
        assert!(!wake.as_mut().enable());
        db.execute_batch("DROP TRIGGER reject_plain").unwrap();

        handle
            .complete(access.clone(), lease(&plain))
            .await
            .unwrap();
        let stale = handle
            .complete_batch(access.clone(), ns.clone(), vec![lease(&plain)])
            .await
            .unwrap();
        assert_eq!(
            stale[0].status,
            crate::broker::delivery::CompleteStatus::LeaseLost
        );
        assert!(!wake.as_mut().enable());

        handle
            .complete(access.clone(), lease(&first))
            .await
            .unwrap();
        assert!(wake.as_mut().enable());
        let second = handle
            .receive(ns.clone(), queue.clone())
            .await
            .unwrap()
            .unwrap();
        let mut wake = std::pin::pin!(here.notified());
        handle
            .complete_batch(
                access.clone(),
                ns.clone(),
                vec![lease(&first), lease(&second)],
            )
            .await
            .unwrap();
        assert!(wake.as_mut().enable());
        let third = handle
            .receive(ns.clone(), queue.clone())
            .await
            .unwrap()
            .unwrap();
        let mut wake = std::pin::pin!(here.notified());
        handle
            .dead_letter(access.clone(), lease(&third))
            .await
            .unwrap();
        assert!(wake.as_mut().enable());
        let last = handle
            .receive(ns.clone(), queue.clone())
            .await
            .unwrap()
            .unwrap();
        let mut wake = std::pin::pin!(here.notified());
        handle.complete(access, lease(&last)).await.unwrap();
        assert!(!wake.as_mut().enable());
        assert!(!unrelated.as_mut().enable());
        assert!(!other_ns.as_mut().enable());
    }
    join(handle, worker).await;
}

#[tokio::test]
async fn guarded_receive_waits_stop_on_key_revocation_policy_change_and_expiry() {
    let (_directory, handle, worker, namespace, target, queue) = start().await;
    let admitted = Arc::new(Snapshot::empty());
    let (active, revisions) = watch::channel(Arc::clone(&admitted));
    let start_poll = |guard| {
        let (entered, waiting) = oneshot::channel();
        let request = ReceiveBatchRequest {
            transport: Transport::Http,
            access: ConsumerAccess::Trusted,
            namespace: namespace.clone(),
            target: queue.clone(),
            limit: 1,
            guard: Some(guard),
        };
        let receiver = handle.clone();
        let poll = tokio::spawn(async move {
            let mut entered = Some(entered);
            receiver
                .wait_for_deliveries(request, LONG_WAIT, || {
                    if let Some(entered) = entered.take() {
                        let _ = entered.send(());
                    }
                    ready(())
                })
                .await
        });
        (poll, waiting)
    };

    let key = handle
        .issue_api_key(
            namespace.clone(),
            "worker".parse().unwrap(),
            Duration::from_secs(60),
            Audit {
                actor: "unix:20001".into(),
                action: "key.issue",
                target: "veyra/worker".into(),
            },
        )
        .await
        .unwrap();
    let (poll, waiting) = start_poll(AccessGuard::new(
        revisions.clone(),
        Arc::clone(&admitted),
        Some(key.info.id),
        key.info.expires_at,
    ));
    timeout(TEST_TIMEOUT, waiting).await.unwrap().unwrap();
    handle
        .revoke_api_key_audited(
            namespace.clone(),
            key.info.id,
            Audit {
                actor: "unix:20001".into(),
                action: "key.revoke",
                target: key.info.id.to_wire_string(),
            },
        )
        .await
        .unwrap();
    assert!(matches!(
        timeout(TEST_TIMEOUT, poll).await.unwrap().unwrap(),
        Err(StoreError::CredentialInvalid)
    ));

    let (poll, waiting) = start_poll(AccessGuard::new(
        revisions.clone(),
        Arc::clone(&admitted),
        None,
        None,
    ));
    timeout(TEST_TIMEOUT, waiting).await.unwrap().unwrap();
    let updated = Arc::new(Snapshot::parse(1, "version = 1").unwrap());
    active.send_replace(Arc::clone(&updated));
    assert!(matches!(
        timeout(TEST_TIMEOUT, poll).await.unwrap().unwrap(),
        Err(StoreError::AccessChanged)
    ));

    let expiry = SystemTime::now() + Duration::from_millis(100);
    let (poll, _waiting) = start_poll(AccessGuard::new(revisions, updated, None, Some(expiry)));
    assert!(matches!(
        timeout(TEST_TIMEOUT, poll).await.unwrap().unwrap(),
        Err(StoreError::CredentialInvalid)
    ));

    let message = publish(&handle, &namespace, &target).await;
    let delivery = handle.receive(namespace, queue).await.unwrap().unwrap();
    assert_eq!(delivery.message().id(), message);
    join(handle, worker).await;
}

#[tokio::test]
async fn authenticated_commands_recheck_policy_and_credentials_on_the_worker() {
    let (_directory, handle, worker, namespace, target, queue) = start().await;
    let admitted = Arc::new(Snapshot::empty());
    let (active, revisions) = watch::channel(Arc::clone(&admitted));
    let guard = AccessGuard::new(revisions.clone(), admitted, None, None);
    let stale = handle.with_access_guard(Some(guard));
    let updated = Arc::new(Snapshot::parse(1, "version = 1").unwrap());
    active.send_replace(updated.clone());

    let new_message = || message_with_key(target.clone(), Bytes::from_static(b"job"), None);
    assert!(matches!(
        stale.publish(namespace.clone(), new_message()).await,
        Err(StoreError::AccessChanged)
    ));
    assert!(matches!(
        stale
            .execute_on_worker::<()>("test", |_| panic!(
                "revoked management write reached the store"
            ))
            .await,
        Err(StoreError::AccessChanged)
    ));

    publish(&handle, &namespace, &target).await;
    let delivery = handle
        .receive(namespace.clone(), queue.clone())
        .await
        .unwrap()
        .unwrap();
    let settlement =
        || LeaseSettlement::new(namespace.clone(), delivery.id(), delivery.lease().token());
    assert!(matches!(
        stale.complete(ConsumerAccess::Trusted, settlement()).await,
        Err(StoreError::AccessChanged)
    ));

    let expiry = SystemTime::now() - Duration::from_secs(1);
    let expired = handle.with_access_guard(Some(AccessGuard::new(
        revisions.clone(),
        updated.clone(),
        None,
        Some(expiry),
    )));
    assert!(matches!(
        expired
            .complete_batch(
                ConsumerAccess::Trusted,
                namespace.clone(),
                vec![settlement()]
            )
            .await,
        Err(StoreError::CredentialInvalid)
    ));

    let key = handle
        .issue_api_key(
            namespace.clone(),
            "worker".parse().unwrap(),
            Duration::from_secs(60),
            Audit {
                actor: "test".into(),
                action: "key.issue",
                target: "veyra/worker".into(),
            },
        )
        .await
        .unwrap();
    let revoked = handle.with_access_guard(Some(AccessGuard::new(
        revisions,
        updated,
        Some(key.info.id),
        key.info.expires_at,
    )));
    handle
        .revoke_api_key_audited(
            namespace.clone(),
            key.info.id,
            Audit {
                actor: "test".into(),
                action: "key.revoke",
                target: "veyra/worker".into(),
            },
        )
        .await
        .unwrap();
    assert!(matches!(
        revoked.publish(namespace.clone(), new_message()).await,
        Err(StoreError::CredentialInvalid)
    ));
    handle
        .complete(ConsumerAccess::Trusted, settlement())
        .await
        .unwrap();
    assert!(handle.receive(namespace, queue).await.unwrap().is_none());
    drop((stale, expired, revoked));
    join(handle, worker).await;
}

#[tokio::test]
async fn concurrent_batch_receives_do_not_overlap() {
    let (_directory, handle, worker, namespace, target, queue) = start().await;
    let mut published = HashSet::new();
    for _ in 0..8 {
        published.insert(publish(&handle, &namespace, &target).await);
    }
    let barrier = Arc::new(Barrier::new(4));
    let mut consumers = Vec::new();
    for _ in 0..3 {
        let (consumer, namespace, queue) = (handle.clone(), namespace.clone(), queue.clone());
        let barrier = Arc::clone(&barrier);
        consumers.push(tokio::spawn(async move {
            barrier.wait().await;
            consumer
                .receive_batch(ConsumerAccess::Trusted, namespace, queue, 3)
                .await
                .unwrap()
        }));
    }
    timeout(TEST_TIMEOUT, async {
        barrier.wait().await;
        let mut ids = HashSet::new();
        let mut messages = HashSet::new();
        for consumer in consumers {
            let batch = consumer.await.unwrap();
            assert!(batch.len() <= 3);
            for delivery in batch {
                assert!(ids.insert(delivery.id()), "duplicate reservation");
                assert!(messages.insert(delivery.message().id()));
                assert_eq!(delivery.attempt_count().get(), 1);
            }
        }
        assert_eq!(ids.len(), 8);
        assert_eq!(messages, published);
        assert!(
            handle
                .receive_batch(ConsumerAccess::Trusted, namespace, queue, 3)
                .await
                .unwrap()
                .is_empty()
        );
    })
    .await
    .unwrap();
    join(handle, worker).await;
}

#[tokio::test]
async fn long_poll_returns_after_publish() {
    let (_directory, handle, worker, namespace, target, queue) = start().await;
    let topic = PublishTarget::Topic("work".parse().unwrap());
    handle
        .create_entity(EntityKey::new(namespace.clone(), topic.clone()))
        .await
        .unwrap();
    handle
        .create_subscription(subscription("veyra", "work", "audit", &["work.*"]))
        .await
        .unwrap();
    let subscription = DeliveryTarget::Subscription {
        topic: "work".parse().unwrap(),
        subscription: "audit".parse().unwrap(),
    };

    let consumer = handle.clone();
    for (publish_target, receive_target) in [(target, queue), (topic, subscription)] {
        timeout(TEST_TIMEOUT, async {
            let mut waiting = std::pin::pin!(consumer.receive_wait(
                ConsumerAccess::Trusted,
                namespace.clone(),
                receive_target.clone(),
                3,
                LONG_WAIT
            ));
            let id = tokio::select! {
                biased;
                _ = &mut waiting => panic!("receive finished before publication"),
                id = publish(&handle, &namespace, &publish_target) => id,
            };
            let batch = waiting.await.unwrap();
            assert_eq!(batch.len(), 1);
            assert_eq!(batch[0].message().id(), id);
            assert_eq!(batch[0].target(), &receive_target);
        })
        .await
        .unwrap();
    }
    drop(consumer);
    join(handle, worker).await;
}

#[tokio::test]
async fn long_poll_returns_empty_batch_on_timeout() {
    let (_directory, handle, worker, namespace, _, queue) = start().await;
    let wait = Duration::from_millis(35);
    let started = Instant::now();
    let batch = timeout(
        TEST_TIMEOUT,
        handle.receive_wait(ConsumerAccess::Trusted, namespace, queue, 1, wait),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(batch.is_empty());
    assert!(started.elapsed() >= wait);
    join(handle, worker).await;
}

#[tokio::test]
async fn long_poll_wakes_for_scheduled_delivery() {
    let (directory, handle, worker, namespace, target, queue) = start().await;
    let id = publish(&handle, &namespace, &target).await;
    let original = handle
        .receive(namespace.clone(), queue.clone())
        .await
        .unwrap()
        .unwrap();

    let consumer = handle.clone();
    let after_abandon = timeout(TEST_TIMEOUT, async {
        let mut waiting = std::pin::pin!(consumer.receive_wait(ConsumerAccess::Trusted, namespace.clone(), queue.clone(), 2, LONG_WAIT));
        tokio::select! {
            biased;
            _ = &mut waiting => panic!("leased delivery returned before abandon"),
            result = handle.abandon(ConsumerAccess::Trusted, LeaseSettlement::new(namespace.clone(), original.id(), original.lease().token())) => result.unwrap(),
        }
        let retry_at: i64 = Connection::open(directory.path().join("spool.db")).unwrap().query_row(
            "SELECT available_at_unix_ms FROM deliveries WHERE id = ?1",
            [i64::try_from(original.id().as_u64()).unwrap()],
            |row| row.get(0),
        ).unwrap();
        let batch = waiting.await.unwrap();
        assert_eq!(batch.len(), 1);
        assert!(system_time_to_unix_ms(SystemTime::now()).unwrap() >= retry_at);
        batch.into_iter().next().unwrap()
    }).await.unwrap();
    assert_eq!(after_abandon.id(), original.id());
    assert_eq!(after_abandon.message().id(), id);
    assert_eq!(after_abandon.attempt_count().get(), 2);
    assert_ne!(after_abandon.lease().token(), original.lease().token());
    handle
        .complete(
            ConsumerAccess::Trusted,
            LeaseSettlement::new(
                namespace.clone(),
                after_abandon.id(),
                after_abandon.lease().token(),
            ),
        )
        .await
        .unwrap();

    let id = publish(&handle, &namespace, &target).await;
    let original = handle
        .receive(namespace.clone(), queue.clone())
        .await
        .unwrap()
        .unwrap();
    let expiry = system_time_to_unix_ms(SystemTime::now()).unwrap() + 250;
    assert_eq!(
        Connection::open(directory.path().join("spool.db"))
            .unwrap()
            .execute(
                "UPDATE deliveries SET lease_expires_at_unix_ms = ?1 WHERE id = ?2",
                params![expiry, i64::try_from(original.id().as_u64()).unwrap()],
            )
            .unwrap(),
        1
    );
    let batch = timeout(
        TEST_TIMEOUT,
        consumer.receive_wait(ConsumerAccess::Trusted, namespace, queue, 2, LONG_WAIT),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(system_time_to_unix_ms(SystemTime::now()).unwrap() >= expiry + 1_000);
    assert_eq!(batch.len(), 1);
    assert_eq!(batch[0].id(), original.id());
    assert_eq!(batch[0].message().id(), id);
    assert_eq!(batch[0].attempt_count().get(), 2);
    assert_ne!(batch[0].lease().token(), original.lease().token());
    drop(consumer);
    join(handle, worker).await;
}

#[tokio::test]
async fn long_poll_does_not_lose_notification() {
    let (_directory, handle, worker, namespace, target, queue) = start().await;
    let (empty, observed_empty) = oneshot::channel();
    let (release, proceed) = oneshot::channel();
    let consumer = handle.clone();
    let receive_namespace = namespace.clone();
    let waiting = tokio::spawn(async move {
        let mut gate = Some((empty, proceed));
        consumer
            .receive_wait_with(
                ConsumerAccess::Trusted,
                receive_namespace,
                queue,
                2,
                LONG_WAIT,
                || {
                    let (empty, proceed) = gate
                        .take()
                        .expect("consumer should receive the publication next");
                    async move {
                        empty.send(()).unwrap();
                        proceed.await.unwrap();
                    }
                },
            )
            .await
    });

    timeout(TEST_TIMEOUT, async {
        observed_empty.await.unwrap();
        let (response, result) = oneshot::channel();
        drop(result);
        let message = message_with_key(
            target.clone(),
            Bytes::from_static(b"published without response"),
            None,
        );
        assert!(
            handle
                .sender
                .try_send(QueuedCommand::new(MessageStoreCommand::Publish(
                    PublishCommand {
                        namespace: namespace.clone(),
                        message: Box::new(message),
                        response,
                    }
                )))
                .is_ok()
        );
        // This command replies only after the publish has committed and sent its notification.
        assert!(
            handle
                .entity_exists(EntityKey::new(namespace, target))
                .await
                .unwrap()
        );
        release.send(()).unwrap();
        let batch = waiting.await.unwrap().unwrap();
        assert_eq!(batch.len(), 1);
        assert_eq!(
            batch[0].message().message().payload().as_ref(),
            b"published without response"
        );
    })
    .await
    .unwrap();
    join(handle, worker).await;
}

#[tokio::test]
async fn long_poll_preserves_deadline_and_worker_lifecycle() {
    let (_directory, handle, worker, namespace, target, queue) = start().await;
    let unrelated = PublishTarget::Queue("unrelated".parse().unwrap());
    handle
        .create_entity(EntityKey::new(namespace.clone(), unrelated.clone()))
        .await
        .unwrap();

    let (stop, mut stopped) = oneshot::channel();
    let (producer, publish_namespace) = (handle.clone(), namespace.clone());
    let activity = tokio::spawn(async move {
        let mut ticks = interval(Duration::from_millis(25));
        let mut count = 0;
        loop {
            tokio::select! {
                biased;
                _ = &mut stopped => return count,
                _ = ticks.tick() => {
                    publish(&producer, &publish_namespace, &unrelated).await;
                    count += 1;
                }
            }
        }
    });

    let wait = Duration::from_millis(250);
    let started = Instant::now();
    let batch = timeout(
        TEST_TIMEOUT,
        handle.receive_wait(
            ConsumerAccess::Trusted,
            namespace.clone(),
            queue.clone(),
            1,
            wait,
        ),
    )
    .await
    .expect("unrelated notifications must not reset the deadline")
    .unwrap();
    assert!(batch.is_empty());
    assert!(started.elapsed() >= wait);
    stop.send(()).unwrap();
    assert!(timeout(TEST_TIMEOUT, activity).await.unwrap().unwrap() >= 2);

    let (empty, observed_empty) = oneshot::channel();
    let (consumer, receive_namespace, receive_target) =
        (handle.clone(), namespace.clone(), queue.clone());
    let waiting = tokio::spawn(async move {
        let mut empty = Some(empty);
        consumer
            .receive_wait_with(
                ConsumerAccess::Trusted,
                receive_namespace,
                receive_target,
                1,
                LONG_WAIT,
                || {
                    if let Some(empty) = empty.take() {
                        empty.send(()).unwrap();
                    }
                    ready(())
                },
            )
            .await
    });
    timeout(TEST_TIMEOUT, observed_empty)
        .await
        .unwrap()
        .unwrap();
    waiting.abort();
    assert!(
        timeout(TEST_TIMEOUT, waiting)
            .await
            .unwrap()
            .err()
            .unwrap()
            .is_cancelled()
    );

    timeout(TEST_TIMEOUT, async {
        let id = publish(&handle, &namespace, &target).await;
        let batch = handle
            .receive_batch(ConsumerAccess::Trusted, namespace, queue, 1)
            .await
            .unwrap();
        assert_eq!(batch.len(), 1);
        assert_eq!(batch[0].message().id(), id);
    })
    .await
    .unwrap();
    join(handle, worker).await;
}

#[tokio::test]
async fn receive_rejects_invalid_parameters() {
    let (_directory, handle, worker, namespace, target, queue) = start().await;
    for limit in [0, 101] {
        assert!(matches!(
            handle
                .receive_wait(
                    ConsumerAccess::Trusted,
                    namespace.clone(),
                    queue.clone(),
                    limit,
                    Duration::ZERO
                )
                .await,
            Err(StoreError::InvalidReceiveLimit)
        ));
        assert!(matches!(
            handle
                .receive_batch(
                    ConsumerAccess::Trusted,
                    namespace.clone(),
                    queue.clone(),
                    limit
                )
                .await,
            Err(StoreError::InvalidReceiveLimit)
        ));
    }
    assert!(matches!(
        handle
            .receive_wait(
                ConsumerAccess::Trusted,
                namespace.clone(),
                queue.clone(),
                1,
                Duration::from_secs(31)
            )
            .await,
        Err(StoreError::InvalidReceiveWait)
    ));
    timeout(TEST_TIMEOUT, async {
        assert!(
            handle
                .receive_wait(
                    ConsumerAccess::Trusted,
                    namespace.clone(),
                    queue.clone(),
                    1,
                    Duration::ZERO
                )
                .await
                .unwrap()
                .is_empty()
        );
        let id = publish(&handle, &namespace, &target).await;
        let batch = handle
            .receive_wait(
                ConsumerAccess::Trusted,
                namespace.clone(),
                queue,
                100,
                Duration::from_secs(30),
            )
            .await
            .unwrap();
        assert_eq!(batch.len(), 1);
        assert_eq!(batch[0].message().id(), id);

        let missing = DeliveryTarget::Queue("missing".parse().unwrap());
        assert!(matches!(
            handle
                .receive_wait(
                    ConsumerAccess::Trusted,
                    namespace,
                    missing,
                    1,
                    Duration::from_secs(30)
                )
                .await,
            Err(StoreError::TargetNotFound)
        ));
    })
    .await
    .unwrap();
    join(handle, worker).await;
}

#[tokio::test]
async fn bounded_recovery_allows_other_targets_and_competing_receives_between_blocks() {
    use crate::broker::store::consume::RECOVERY_BUDGET;

    let (dir, handle, worker, ns, target, queue) = start().await;
    let other = PublishTarget::Queue("other".parse().unwrap());
    handle
        .create_entity(EntityKey::new(ns.clone(), other.clone()))
        .await
        .unwrap();
    for _ in 0..2 * RECOVERY_BUDGET {
        publish(&handle, &ns, &target).await;
    }
    let db = Connection::open(dir.path().join("spool.db")).unwrap();
    db.execute("UPDATE deliveries SET attempt_count=5", [])
        .unwrap();
    let first = publish(&handle, &ns, &target).await;
    let second = publish(&handle, &ns, &target).await;

    let (paused, reached_block) = oneshot::channel();
    let (release, resume) = oneshot::channel();
    let mut gate = Some((paused, resume));
    let waiting = handle.receive_wait_with(
        ConsumerAccess::Trusted,
        ns.clone(),
        queue.clone(),
        1,
        LONG_WAIT,
        || {
            let gate = gate.take();
            async move {
                if let Some((paused, resume)) = gate {
                    paused.send(()).unwrap();
                    resume.await.unwrap();
                }
            }
        },
    );
    let intervening = async {
        reached_block.await.unwrap();
        publish(&handle, &ns, &other).await;
        let count: i64 = db
            .query_row(
                "SELECT count(*) FROM deliveries WHERE state='dead_lettered'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(count, RECOVERY_BUDGET as i64);
        let batch = handle
            .receive_wait(
                ConsumerAccess::Trusted,
                ns.clone(),
                queue.clone(),
                1,
                Duration::ZERO,
            )
            .await
            .unwrap();
        assert_eq!(batch[0].message().id(), first);
        release.send(()).unwrap();
    };
    let (batch, ()) = timeout(TEST_TIMEOUT, async { tokio::join!(waiting, intervening) })
        .await
        .unwrap();
    assert_eq!(batch.unwrap()[0].message().id(), second);
    join(handle, worker).await;
}

#[tokio::test]
async fn paused_receive_wait_restarts_on_committed_resume() {
    let (_directory, handle, worker, namespace, publish_target, target) = start().await;
    let before_pause = publish(&handle, &namespace, &publish_target).await;
    let already_leased = handle
        .receive(namespace.clone(), target.clone())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(already_leased.message().id(), before_pause);
    handle
        .set_delivery_state(namespace.clone(), target.clone(), true, "test".into())
        .await
        .unwrap();
    let pending = publish(&handle, &namespace, &publish_target).await;
    assert!(
        handle
            .receive(namespace.clone(), target.clone())
            .await
            .unwrap()
            .is_none()
    );

    let request = ReceiveBatchRequest {
        transport: Transport::Http,
        access: ConsumerAccess::Trusted,
        namespace: namespace.clone(),
        target: target.clone(),
        limit: 1,
        guard: None,
    };
    let (waiting, started) = oneshot::channel();
    let poll = tokio::spawn({
        let handle = handle.clone();
        let mut waiting = Some(waiting);
        async move {
            handle
                .wait_for_deliveries(request, LONG_WAIT, || {
                    if let Some(waiting) = waiting.take() {
                        let _ = waiting.send(());
                    }
                    ready(())
                })
                .await
        }
    });
    timeout(TEST_TIMEOUT, started).await.unwrap().unwrap();
    assert!(!poll.is_finished());
    handle
        .complete(
            ConsumerAccess::Trusted,
            LeaseSettlement::new(
                namespace.clone(),
                already_leased.id(),
                already_leased.lease().token(),
            ),
        )
        .await
        .unwrap();
    handle
        .set_delivery_state(namespace.clone(), target, false, "test".into())
        .await
        .unwrap();
    let delivered = timeout(TEST_TIMEOUT, poll).await.unwrap().unwrap().unwrap();
    assert_eq!(delivered[0].message().id(), pending);

    join(handle, worker).await;
}
