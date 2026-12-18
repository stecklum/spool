use crate::broker::store::LATEST_SCHEMA_VERSION;
use crate::broker::{message::MessageTtl, retry::DeadLetterReason};

use super::super::super::tests::LEASE_RECOVERY_SCHEMA;
use super::*;

fn dead_letter_fields(connection: &Connection, id: DeliveryId) -> (Option<String>, Option<i64>) {
    connection
        .query_row(
            "SELECT dead_letter_reason, dead_lettered_at_unix_ms FROM deliveries WHERE id = ?1",
            [delivery_id_to_sql(id).unwrap()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap()
}

fn assert_dead_letter(
    connection: &Connection,
    id: DeliveryId,
    attempt_count: i64,
    reason: DeadLetterReason,
    at: i64,
) {
    let state = delivery_state(connection, id).unwrap();
    assert_eq!(state.state, "dead_lettered");
    assert_eq!(state.attempt_count, attempt_count);
    assert!(state.token.is_none());
    assert_eq!(state.expires_at, None);
    assert_eq!(state.completed_at, None);
    assert_eq!(
        dead_letter_fields(connection, id),
        (Some(reason.as_str().into()), Some(at))
    );
}

pub(super) fn publish_ttl_at(
    store: &mut SqliteMessageStore,
    namespace: &EntityName,
    target: &PublishTarget,
    payload: &'static [u8],
    accepted_at: i64,
    ttl_ms: i64,
) -> (MessageId, NewMessage) {
    let message = message_with_key(target.clone(), Bytes::from_static(payload), None)
        .with_ttl(MessageTtl::try_from(u64::try_from(ttl_ms).unwrap()).unwrap());
    let receipt = created(store.publish(namespace, message.clone()).unwrap());
    let sql_id = message_id_to_sql(receipt.message_id()).unwrap();
    store.connection.execute(
        "UPDATE messages SET accepted_at_unix_ms = ?1, acceptance_expires_at_unix_ms = ?1 + ttl_ms WHERE id = ?2",
        params![accepted_at, sql_id],
    ).unwrap();
    store
        .connection
        .execute(
            "UPDATE deliveries SET available_at_unix_ms = ?1 WHERE message_id = ?2",
            params![accepted_at, sql_id],
        )
        .unwrap();
    (receipt.message_id(), message)
}

fn find_delivery(
    connection: &Connection,
    message_id: MessageId,
    subscription: Option<&str>,
) -> DeliveryId {
    let id = connection
        .query_row(
            "SELECT id FROM deliveries WHERE message_id = ?1 AND subscription_name IS ?2",
            params![message_id_to_sql(message_id).unwrap(), subscription],
            |row| row.get(0),
        )
        .unwrap();
    delivery_id_from_sql(id).unwrap()
}

fn assert_empty(store: &mut SqliteMessageStore, ns: &EntityName, target: &DeliveryTarget, at: u64) {
    assert!(
        store
            .receive_with_clock(ns, target, || time(at))
            .unwrap()
            .is_none()
    );
}

#[test]
fn store_migrates_from_v5_preserving_existing_deliveries() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("spool.db");
    let namespace: EntityName = "veyra".parse().unwrap();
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
        LEASE_RECOVERY_SCHEMA,
    ] {
        tx.execute_batch(schema).unwrap();
    }
    tx.execute_batch("INSERT INTO queues VALUES ('veyra', 'jobs'), ('veyra', 'historical');")
        .unwrap();
    let mut fixtures = Vec::new();
    for (queue, state, attempts, expires, completed) in [
        ("jobs", "available", 0, None, None),
        ("jobs", "leased", 1, Some(130_000), None),
        ("jobs", "completed", 2, None, Some(110_000)),
        ("historical", "available", 7, None, None),
    ] {
        tx.execute(
            INSERT_HISTORICAL_MESSAGE,
            params![
                namespace.as_str(),
                "queue",
                queue,
                "work.check_requested",
                "application/octet-stream",
                &b"historical"[..],
                "[]",
                None::<String>,
                None::<String>,
                90_000,
            ],
        )
        .unwrap();
        let message_id = tx.last_insert_rowid();
        let token = expires.map(|_| LeaseToken::generate());
        tx.execute(
            "INSERT INTO deliveries (
                namespace, message_id, target_kind, target_name, state, attempt_count,
                available_at_unix_ms, lease_token, lease_expires_at_unix_ms, completed_at_unix_ms
            ) VALUES (?1, ?2, 'queue', ?3, ?4, ?5, 90000, ?6, ?7, ?8)",
            params![
                namespace.as_str(),
                message_id,
                queue,
                state,
                attempts,
                token.as_ref().map(|token| token.as_bytes().as_slice()),
                expires,
                completed,
            ],
        )
        .unwrap();
        let id = delivery_id_from_sql(tx.last_insert_rowid()).unwrap();
        fixtures.push((id, message_id, delivery_state(&tx, id).unwrap()));
    }
    tx.pragma_update(None, "user_version", 5).unwrap();
    tx.commit().unwrap();
    drop(connection);

    let mut store = SqliteMessageStore::open(&path).unwrap();
    assert_eq!(
        store
            .connection
            .pragma_query_one::<i64>(None, "user_version")
            .unwrap(),
        LATEST_SCHEMA_VERSION
    );
    for (id, sql_id, previous) in &fixtures {
        assert!(delivery_state(&store.connection, *id).as_ref() == Some(previous));
        assert_eq!(dead_letter_fields(&store.connection, *id), (None, None));
        let message = store
            .get_message(&namespace, message_id_from_sql(*sql_id).unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(message.message().payload().as_ref(), b"historical");
        assert_eq!(message.message().ttl(), None);
        assert_eq!(message.accepted_at(), time(90_000));
    }
    for index in ["messages_by_expiry", "deliveries_dead_letters"] {
        let exists: bool = store
            .connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type = 'index' AND name = ?1)",
                [index],
                |row| row.get(0),
            )
            .unwrap();
        assert!(exists, "missing index {index}");
    }

    let historical = DeliveryTarget::Queue("historical".parse().unwrap());
    assert_empty(&mut store, &namespace, &historical, 100_000);
    assert_dead_letter(
        &store.connection,
        fixtures[3].0,
        7,
        DeadLetterReason::MaxAttemptsExceeded,
        100_000,
    );

    for sql in [
        "UPDATE messages SET ttl_ms = 1000 WHERE id = 1",
        "UPDATE messages SET ttl_ms = 1000, acceptance_expires_at_unix_ms = 92000 WHERE id = 1",
        "UPDATE deliveries SET state = 'dead_lettered' WHERE id = 1",
        "UPDATE deliveries SET dead_letter_reason = 'max_attempts', dead_lettered_at_unix_ms = 100000 WHERE id = 1",
    ] {
        let error = store.connection.execute(sql, []).unwrap_err();
        assert_eq!(
            error.sqlite_error_code(),
            Some(rusqlite::ErrorCode::ConstraintViolation)
        );
    }
}

#[test]
fn abandon_schedules_exponential_retries_until_dead_lettered() {
    let directory = tempfile::tempdir().unwrap();
    let mut store = SqliteMessageStore::open(&directory.path().join("spool.db")).unwrap();
    let namespace: EntityName = "veyra".parse().unwrap();
    store.create_namespace(&namespace).unwrap();
    let (target, delivery_target) = create_queue(&mut store, &namespace, "jobs");
    for (payload, complete_final) in [(&b"poison"[..], false), (&b"works"[..], true)] {
        let (id, message_id, _) =
            publish_queue_at(&mut store, &namespace, &target, payload, 90_000);

        let mut now = 100_000;
        for (retries, delay) in (1_i64..).zip([1_000, 2_000, 4_000, 8_000]) {
            let attempt = receive_at(&mut store, &namespace, &delivery_target, now);
            assert_eq!(attempt.id(), id);
            assert_eq!(attempt.message().id(), message_id);
            store
                .abandon_with_clock(
                    &ConsumerAccess::Trusted,
                    &LeaseSettlement::new(namespace.clone(), id, attempt.lease().token()),
                    || time(now),
                )
                .unwrap();
            assert_eq!(
                attempt.attempt_count().get(),
                u64::try_from(retries).unwrap()
            );
            assert_eq!(
                assert_available(&store.connection, id, retries),
                i64::try_from(now + delay).unwrap()
            );
            assert_eq!(dead_letter_fields(&store.connection, id), (None, None));
            assert_empty(&mut store, &namespace, &delivery_target, now + delay - 1);
            now += delay;
        }
        assert_eq!(now, 115_000);
        let last = receive_at(&mut store, &namespace, &delivery_target, now);
        assert_eq!(last.id(), id);
        assert_eq!(last.attempt_count().get(), 5);
        let token = last.lease().token();
        if complete_final {
            store
                .complete_with_clock(
                    &ConsumerAccess::Trusted,
                    &LeaseSettlement::new(namespace.clone(), id, token),
                    || time(now),
                )
                .unwrap();
            assert_eq!(assert_completed(&store.connection, id, 5), 115_000);
        } else {
            store
                .abandon_with_clock(
                    &ConsumerAccess::Trusted,
                    &LeaseSettlement::new(namespace.clone(), id, token),
                    || time(now),
                )
                .unwrap();
            assert_dead_letter(
                &store.connection,
                id,
                5,
                DeadLetterReason::MaxAttemptsExceeded,
                115_000,
            );
        }
        assert_empty(&mut store, &namespace, &delivery_target, 120_000);
    }
}

#[test]
fn expired_leases_follow_retry_policy_across_restart() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("spool.db");
    let mut store = SqliteMessageStore::open(&path).unwrap();
    let namespace: EntityName = "veyra".parse().unwrap();
    store.create_namespace(&namespace).unwrap();
    let (target, delivery_target) = create_queue(&mut store, &namespace, "jobs");
    let (id, _, _) = publish_queue_at(&mut store, &namespace, &target, b"lease", 90_000);
    let first = receive_at(&mut store, &namespace, &delivery_target, 100_000);
    assert_eq!(first.id(), id);
    let old = first.lease().token();
    assert_empty(&mut store, &namespace, &delivery_target, 129_999);
    assert_eq!(
        delivery_state(&store.connection, id).unwrap().expires_at,
        Some(130_000)
    );
    assert_empty(&mut store, &namespace, &delivery_target, 130_000);
    assert_eq!(assert_available(&store.connection, id, 1), 131_000);
    drop(store);

    let mut store = SqliteMessageStore::open(&path).unwrap();
    assert_eq!(assert_available(&store.connection, id, 1), 131_000);
    assert_empty(&mut store, &namespace, &delivery_target, 130_999);
    let second = receive_at(&mut store, &namespace, &delivery_target, 131_000);
    assert_eq!(second.id(), id);
    assert_eq!(second.attempt_count().get(), 2);
    assert_ne!(second.lease().token(), old);
    let current = delivery_state(&store.connection, id);
    let now = || time(131_000);
    assert!(matches!(
        store.complete_with_clock(
            &ConsumerAccess::Trusted,
            &LeaseSettlement::new(namespace.clone(), id, old),
            now
        ),
        Err(StoreError::LeaseLost)
    ));
    assert!(matches!(
        store.renew_with_clock(
            &ConsumerAccess::Trusted,
            &LeaseSettlement::new(namespace.clone(), id, old),
            now
        ),
        Err(StoreError::LeaseLost)
    ));
    assert!(matches!(
        store.abandon_with_clock(
            &ConsumerAccess::Trusted,
            &LeaseSettlement::new(namespace.clone(), id, old),
            now
        ),
        Err(StoreError::LeaseLost)
    ));
    assert!(delivery_state(&store.connection, id) == current);

    for (expires, due, attempt) in [
        (161_000, 163_000, 3),
        (193_000, 197_000, 4),
        (227_000, 235_000, 5),
    ] {
        assert_empty(&mut store, &namespace, &delivery_target, expires);
        assert_eq!(
            assert_available(&store.connection, id, attempt - 1),
            i64::try_from(due).unwrap()
        );
        assert_empty(&mut store, &namespace, &delivery_target, due - 1);
        let next = receive_at(&mut store, &namespace, &delivery_target, due);
        assert_eq!(next.id(), id);
        assert_eq!(next.attempt_count().get(), u64::try_from(attempt).unwrap());
    }
    assert_empty(&mut store, &namespace, &delivery_target, 265_000);
    assert_dead_letter(
        &store.connection,
        id,
        5,
        DeadLetterReason::MaxAttemptsExceeded,
        265_000,
    );

    let (late_id, _, _) = publish_queue_at(&mut store, &namespace, &target, b"late", 290_000);
    assert_eq!(
        receive_at(&mut store, &namespace, &delivery_target, 300_000).id(),
        late_id
    );
    let recovered = receive_at(&mut store, &namespace, &delivery_target, 350_000);
    assert_eq!(recovered.id(), late_id);
    assert_eq!(recovered.attempt_count().get(), 2);
    assert_eq!(
        delivery_state(&store.connection, late_id)
            .unwrap()
            .available_at,
        331_000
    );
}

fn create_topic(
    store: &mut SqliteMessageStore,
    namespace: &EntityName,
    names: &[&str],
) -> PublishTarget {
    let target = PublishTarget::Topic("work".parse().unwrap());
    store
        .create_entity(&EntityKey::new(namespace.clone(), target.clone()))
        .unwrap();
    for name in names {
        store
            .create_subscription(&subscription(namespace.as_str(), "work", name, &["work.*"]))
            .unwrap();
    }
    target
}

fn subscription_target(name: &str) -> DeliveryTarget {
    DeliveryTarget::Subscription {
        topic: "work".parse().unwrap(),
        subscription: name.parse().unwrap(),
    }
}

#[test]
fn message_ttl_prevents_delivery_and_caps_lease_expiration() {
    let directory = tempfile::tempdir().unwrap();
    let mut store = SqliteMessageStore::open(&directory.path().join("spool.db")).unwrap();
    let namespace: EntityName = "veyra".parse().unwrap();
    store.create_namespace(&namespace).unwrap();
    let target = create_topic(
        &mut store,
        &namespace,
        &["audit", "notifications", "integrations"],
    );
    let (message_id, message) =
        publish_ttl_at(&mut store, &namespace, &target, b"event", 100_000, 60_000);

    let audit = receive_at(
        &mut store,
        &namespace,
        &subscription_target("audit"),
        110_000,
    );
    assert_eq!(audit.message().id(), message_id);
    store
        .complete_with_clock(
            &ConsumerAccess::Trusted,
            &LeaseSettlement::new(namespace.clone(), audit.id(), audit.lease().token()),
            || time(120_000),
        )
        .unwrap();
    let notifications = subscription_target("notifications");
    let leased = receive_at(&mut store, &namespace, &notifications, 145_000);
    assert_eq!(leased.message().id(), message_id);
    assert!(leased.message().message() == &message);
    assert_eq!(leased.lease().expires_at(), time(160_000));
    let (id, token) = (leased.id(), leased.lease().token());
    let (renewed, _) = store
        .renew_with_clock(
            &ConsumerAccess::Trusted,
            &LeaseSettlement::new(namespace.clone(), id, token),
            || time(150_000),
        )
        .unwrap();
    assert_eq!(renewed.expires_at(), time(160_000));
    assert_eq!(renewed.token(), token);
    let expiry = || time(160_000);
    assert!(matches!(
        store.complete_with_clock(
            &ConsumerAccess::Trusted,
            &LeaseSettlement::new(namespace.clone(), id, token),
            expiry
        ),
        Err(StoreError::LeaseLost)
    ));
    assert!(matches!(
        store.renew_with_clock(
            &ConsumerAccess::Trusted,
            &LeaseSettlement::new(namespace.clone(), id, token),
            expiry
        ),
        Err(StoreError::LeaseLost)
    ));
    assert!(matches!(
        store.abandon_with_clock(
            &ConsumerAccess::Trusted,
            &LeaseSettlement::new(namespace.clone(), id, token),
            expiry
        ),
        Err(StoreError::LeaseLost)
    ));
    assert_empty(&mut store, &namespace, &notifications, 160_000);
    assert_dead_letter(
        &store.connection,
        id,
        1,
        DeadLetterReason::TtlExpired,
        160_000,
    );

    let integrations_id = find_delivery(&store.connection, message_id, Some("integrations"));
    assert_available(&store.connection, integrations_id, 0);
    assert_empty(
        &mut store,
        &namespace,
        &subscription_target("integrations"),
        160_000,
    );
    assert_dead_letter(
        &store.connection,
        integrations_id,
        0,
        DeadLetterReason::TtlExpired,
        160_000,
    );
    assert_eq!(assert_completed(&store.connection, audit.id(), 1), 120_000);

    let (queue, queued) = create_queue(&mut store, &namespace, "jobs");
    let (message_id, _) =
        publish_ttl_at(&mut store, &namespace, &queue, b"delayed", 200_000, 60_000);
    let first = receive_at(&mut store, &namespace, &queued, 200_000);
    assert_eq!(first.message().id(), message_id);
    assert_eq!(first.lease().expires_at(), time(230_000));
    let token = first.lease().token();
    let (first_renewal, _) = store
        .renew_with_clock(
            &ConsumerAccess::Trusted,
            &LeaseSettlement::new(namespace.clone(), first.id(), token),
            || time(225_000),
        )
        .unwrap();
    assert_eq!(first_renewal.expires_at(), time(255_000));
    let (capped, _) = store
        .renew_with_clock(
            &ConsumerAccess::Trusted,
            &LeaseSettlement::new(namespace.clone(), first.id(), token),
            || time(240_000),
        )
        .unwrap();
    assert_eq!(capped.expires_at(), time(260_000));
    store
        .abandon_with_clock(
            &ConsumerAccess::Trusted,
            &LeaseSettlement::new(namespace.clone(), first.id(), token),
            || time(259_500),
        )
        .unwrap();
    assert_eq!(assert_available(&store.connection, first.id(), 1), 260_500);
    assert_empty(&mut store, &namespace, &queued, 259_999);
    assert_available(&store.connection, first.id(), 1);

    let (final_id, _) = publish_ttl_at(
        &mut store,
        &namespace,
        &queue,
        b"last attempt",
        259_000,
        1_000,
    );
    store
        .connection
        .execute(
            "UPDATE deliveries SET attempt_count = 4 WHERE message_id = ?1",
            [message_id_to_sql(final_id).unwrap()],
        )
        .unwrap();
    let last = receive_at(&mut store, &namespace, &queued, 259_999);
    assert_eq!(last.message().id(), final_id);
    assert_eq!(last.attempt_count().get(), 5);
    assert_eq!(last.lease().expires_at(), time(260_000));
    assert_empty(&mut store, &namespace, &queued, 260_000);
    assert_dead_letter(
        &store.connection,
        first.id(),
        1,
        DeadLetterReason::TtlExpired,
        260_000,
    );
    assert_dead_letter(
        &store.connection,
        last.id(),
        5,
        DeadLetterReason::TtlExpired,
        260_000,
    );
}

#[test]
fn receive_rolls_back_retry_and_ttl_changes_on_failure() {
    let directory = tempfile::tempdir().unwrap();
    let mut store = SqliteMessageStore::open(&directory.path().join("spool.db")).unwrap();
    let namespace: EntityName = "veyra".parse().unwrap();
    store.create_namespace(&namespace).unwrap();
    let (target, delivery_target) = create_queue(&mut store, &namespace, "jobs");

    let (b, _, _) = publish_queue_at(&mut store, &namespace, &target, b"lease expired", 90_000);
    assert_eq!(
        receive_at(&mut store, &namespace, &delivery_target, 100_000).id(),
        b
    );
    let (a_message, _) = publish_ttl_at(
        &mut store,
        &namespace,
        &target,
        b"TTL expired",
        100_000,
        1_000,
    );
    let a = find_delivery(&store.connection, a_message, None);
    let (c, c_message, original) =
        publish_queue_at(&mut store, &namespace, &target, b"invalid", 120_000);
    let sql_id = message_id_to_sql(c_message).unwrap();
    let update_subject = "UPDATE messages SET subject = ?1 WHERE id = ?2";
    store
        .connection
        .execute(update_subject, params!["work..invalid", sql_id])
        .unwrap();

    let snapshot = |connection: &Connection| {
        [a, b, c].map(|id| {
            (
                delivery_state(connection, id).unwrap(),
                dead_letter_fields(connection, id),
            )
        })
    };
    let previous = snapshot(&store.connection);
    assert!(matches!(
        store.receive_with_clock(&namespace, &delivery_target, || time(140_000)),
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
    let reserved = receive_at(&mut store, &namespace, &delivery_target, 140_000);
    assert_eq!(reserved.id(), c);
    assert_eq!(reserved.attempt_count().get(), 1);
    assert!(reserved.message().message() == &original);
    assert_dead_letter(
        &store.connection,
        a,
        0,
        DeadLetterReason::TtlExpired,
        140_000,
    );
    assert_eq!(assert_available(&store.connection, b, 1), 131_000);
    let next = receive_at(&mut store, &namespace, &delivery_target, 140_000);
    assert_eq!(next.id(), b);
    assert_eq!(next.attempt_count().get(), 2);
}

#[test]
fn message_store_actor_lists_dead_letters_in_target_scope() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("spool.db");
    let mut store = SqliteMessageStore::open(&path).unwrap();
    let namespace: EntityName = "veyra".parse().unwrap();
    let foreign: EntityName = "quantabudget".parse().unwrap();
    store.create_namespace(&namespace).unwrap();
    store.create_namespace(&foreign).unwrap();
    let (target, queue) = create_queue(&mut store, &namespace, "jobs");
    let (other_target, other_queue) = create_queue(&mut store, &namespace, "exports");
    create_queue(&mut store, &foreign, "jobs");
    let topic = create_topic(&mut store, &namespace, &["audit", "notifications"]);
    let audit = subscription_target("audit");
    let notifications = subscription_target("notifications");

    let (a, a_id, a_message) =
        publish_queue_at(&mut store, &namespace, &target, b"attempts", 90_000);
    store
        .connection
        .execute(
            "UPDATE deliveries SET attempt_count = 7 WHERE id = ?1",
            [delivery_id_to_sql(a).unwrap()],
        )
        .unwrap();
    let (b_id, b_message) = publish_ttl_at(&mut store, &namespace, &target, b"ttl", 90_000, 1_000);
    let b = find_delivery(&store.connection, b_id, None);
    assert!(b.as_u64() > a.as_u64());
    assert!(
        store
            .list_dead_letters(&namespace, &queue, 100)
            .unwrap()
            .is_empty()
    );
    assert_available(&store.connection, b, 0);
    assert_empty(&mut store, &namespace, &queue, 100_000);
    let (c_id, c_message) = publish_ttl_at(
        &mut store,
        &namespace,
        &target,
        b"newer dead letter",
        100_000,
        1_000,
    );
    let c = find_delivery(&store.connection, c_id, None);
    assert_empty(&mut store, &namespace, &queue, 101_000);
    let expected = [
        (c, c_id, c_message, 0, DeadLetterReason::TtlExpired, 101_000),
        (b, b_id, b_message, 0, DeadLetterReason::TtlExpired, 100_000),
        (
            a,
            a_id,
            a_message,
            7,
            DeadLetterReason::MaxAttemptsExceeded,
            100_000,
        ),
    ];
    let mut isolated = Vec::new();
    for (ns, publish, consume, data, subscription) in [
        (
            &namespace,
            &other_target,
            &other_queue,
            &b"other queue"[..],
            None,
        ),
        (&foreign, &target, &queue, &b"other namespace"[..], None),
        (&namespace, &topic, &audit, &b"fan-out"[..], Some("audit")),
    ] {
        let (id, contents) = publish_ttl_at(&mut store, ns, publish, data, 90_000, 1_000);
        let delivery_id = find_delivery(&store.connection, id, subscription);
        assert_empty(&mut store, ns, consume, 100_000);
        isolated.push((ns, consume, delivery_id, id, contents));
    }
    let topic_id = isolated[2].3;
    let pending = find_delivery(&store.connection, topic_id, Some("notifications"));
    assert_available(&store.connection, pending, 0);
    drop(store);

    let assert_expected = |letters: &[crate::broker::delivery::DeadLetter]| {
        assert_eq!(letters.len(), expected.len());
        for (letter, (id, message_id, message, attempt, reason, at)) in
            letters.iter().zip(&expected)
        {
            assert_eq!(letter.id(), *id);
            assert_eq!(letter.namespace(), &namespace);
            assert_eq!(letter.target(), &queue);
            assert_eq!(letter.message().id(), *message_id);
            assert!(letter.message().message() == message);
            assert_eq!(letter.attempt_count(), *attempt);
            assert_eq!(letter.reason(), *reason);
            assert_eq!(letter.dead_lettered_at(), time(*at));
        }
    };

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    runtime.block_on(async {
        let deadline = Duration::from_secs(10);
        let (handle, worker) = timeout(deadline, start_message_store(path.clone()))
            .await
            .unwrap()
            .unwrap();
        timeout(deadline, async {
            assert_expected(
                &handle
                    .list_dead_letters(namespace.clone(), queue.clone(), 100)
                    .await
                    .unwrap(),
            );
            let limited = handle
                .list_dead_letters(namespace.clone(), queue.clone(), 1)
                .await
                .unwrap();
            assert_eq!(limited.len(), 1);
            assert_eq!(limited[0].id(), c);
            for (ns, target, id, message_id, message) in &isolated {
                let letters = handle
                    .list_dead_letters((*ns).clone(), (*target).clone(), 100)
                    .await
                    .unwrap();
                assert_eq!(letters.len(), 1);
                let letter = &letters[0];
                assert_eq!(letter.namespace(), *ns);
                assert_eq!(letter.target(), *target);
                assert_eq!(letter.id(), *id);
                assert_eq!(letter.message().id(), *message_id);
                assert!(letter.message().message() == message);
                assert_eq!(letter.attempt_count(), 0);
                assert_eq!(letter.reason(), DeadLetterReason::TtlExpired);
                assert_eq!(letter.dead_lettered_at(), time(100_000));
            }
            assert!(
                handle
                    .list_dead_letters(namespace.clone(), notifications.clone(), 100)
                    .await
                    .unwrap()
                    .is_empty()
            );
            assert!(matches!(
                handle
                    .list_dead_letters(namespace.clone(), subscription_target("missing"), 100)
                    .await,
                Err(StoreError::TargetNotFound)
            ));
            for limit in [0, 101] {
                assert!(matches!(
                    handle
                        .list_dead_letters(namespace.clone(), queue.clone(), limit)
                        .await,
                    Err(StoreError::InvalidDeadLetterLimit)
                ));
            }
            assert!(
                handle
                    .receive(namespace.clone(), queue.clone())
                    .await
                    .unwrap()
                    .is_none()
            );
        })
        .await
        .unwrap();
        drop(handle);
        timeout(deadline, worker.join()).await.unwrap().unwrap();
    });

    let mut reopened = SqliteMessageStore::open(&path).unwrap();
    assert_expected(&reopened.list_dead_letters(&namespace, &queue, 100).unwrap());
    for (ns, target, id, _, _) in isolated {
        assert_eq!(
            reopened.list_dead_letters(ns, target, 1).unwrap()[0].id(),
            id
        );
    }
    assert_available(&reopened.connection, pending, 0);
    let notifications_list = reopened
        .list_dead_letters(&namespace, &notifications, 100)
        .unwrap();
    assert!(notifications_list.is_empty());
}

#[test]
fn optimized_recovery_preserves_delivery_semantics() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = SqliteMessageStore::open(&dir.path().join("spool.db")).unwrap();
    let ns: EntityName = "demo".parse().unwrap();
    store.create_namespace(&ns).unwrap();
    let target = create_topic(&mut store, &ns, &["audit", "notifications"]);
    let audit = subscription_target("audit");
    let (expiring, _) = publish_ttl_at(&mut store, &ns, &target, b"expiring", 100_000, 1_000);
    let (retry, _) = publish_ttl_at(&mut store, &ns, &target, b"retry", 100_000, 60_000);
    let (exhausted, _) = publish_ttl_at(&mut store, &ns, &target, b"exhausted", 100_000, 60_000);
    let expiring_id = find_delivery(&store.connection, expiring, Some("audit"));
    let retry_id = find_delivery(&store.connection, retry, Some("audit"));
    let exhausted_id = find_delivery(&store.connection, exhausted, Some("audit"));
    let sibling = find_delivery(&store.connection, expiring, Some("notifications"));
    let token = LeaseToken::generate();
    let conn = &store.connection;
    for (id, attempts) in [(expiring_id, 5), (retry_id, 1)] {
        conn.execute(
            "UPDATE deliveries SET state='leased', lease_token=?1, lease_expires_at_unix_ms=101000,
                 lease_owner_application='worker', attempt_count=?2 WHERE id=?3",
            params![
                token.as_bytes().as_slice(),
                attempts,
                delivery_id_to_sql(id).unwrap()
            ],
        )
        .unwrap();
    }
    conn.execute(
        "UPDATE deliveries SET attempt_count=5 WHERE id=?1",
        [delivery_id_to_sql(exhausted_id).unwrap()],
    )
    .unwrap();
    for (sql, index) in [
        (
            include_str!("../../scripts/expire_deliveries.sql"),
            "deliveries_active_ttl",
        ),
        (
            include_str!("../../scripts/dead_letter_exhausted.sql"),
            "deliveries_exhausted",
        ),
    ] {
        for (kind, name, subscription) in
            [("queue", "jobs", None), ("topic", "work", Some("audit"))]
        {
            let mut values = vec![
                rusqlite::types::Value::from("demo".to_owned()),
                kind.to_owned().into(),
                name.to_owned().into(),
                subscription.map(str::to_owned).into(),
                101_000_i64.into(),
                (RECOVERY_BUDGET as i64).into(),
            ];
            if index == "deliveries_active_ttl" {
                values.push(101_000_i64.into());
            }
            let plan = conn
                .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
                .unwrap()
                .query_map(rusqlite::params_from_iter(values), |row| {
                    row.get::<_, String>(3)
                })
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap();
            assert!(plan.iter().any(|row| row.contains(index)), "{plan:?}");
            println!("SQLite {} {kind} {index}: {plan:?}", rusqlite::version());
        }
    }
    assert_empty(&mut store, &ns, &audit, 101_000);
    let conn = &store.connection;
    assert_dead_letter(conn, expiring_id, 5, DeadLetterReason::TtlExpired, 101_000);
    assert_dead_letter(
        conn,
        exhausted_id,
        5,
        DeadLetterReason::MaxAttemptsExceeded,
        101_000,
    );
    assert!(assert_available(conn, retry_id, 1) > 101_000);
    assert_available(conn, sibling, 0);
    let owners: i64 = conn
        .query_row(
            "SELECT count(*) FROM deliveries WHERE lease_owner_application IS NOT NULL",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(owners, 0);
}

#[test]
fn bounded_recovery_shares_budget_and_preserves_ttl_priority() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = SqliteMessageStore::open(&dir.path().join("spool.db")).unwrap();
    let ns: EntityName = "demo".parse().unwrap();
    store.create_namespace(&ns).unwrap();
    let target = create_topic(&mut store, &ns, &["audit", "sibling"]);
    let audit = subscription_target("audit");
    for index in 0..3 * RECOVERY_BUDGET + 1 {
        let ttl = if index <= RECOVERY_BUDGET {
            1000
        } else {
            60_000
        };
        let (id, _) = publish_ttl_at(&mut store, &ns, &target, b"job", 100_000, ttl);
        let id = delivery_id_to_sql(find_delivery(&store.connection, id, Some("audit"))).unwrap();
        if index < 2 * RECOVERY_BUDGET {
            store
                .connection
                .execute(
                    "UPDATE deliveries SET state='leased', lease_token=zeroblob(16),
                 lease_expires_at_unix_ms=101000, lease_owner_application='worker',
                 attempt_count=5 WHERE id=?1",
                    [id],
                )
                .unwrap();
        } else {
            store
                .connection
                .execute("UPDATE deliveries SET attempt_count=5 WHERE id=?1", [id])
                .unwrap();
        }
    }
    let (ready, _) = publish_ttl_at(&mut store, &ns, &target, b"ready", 100_000, 60_000);
    let budget = RECOVERY_BUDGET as i64;
    for block in 1..=4 {
        let batch = store
            .receive_batch_with_clock(&ConsumerAccess::Trusted, &ns, &audit, 1, || time(101_000))
            .unwrap();
        assert_eq!(batch.continue_recovery, block < 4);
        assert!(batch.next_wakeup_at_unix_ms.is_none());
        if batch.continue_recovery {
            assert!(batch.deliveries.is_empty());
        } else {
            assert_eq!(batch.deliveries.len(), 1);
            assert_eq!(batch.deliveries[0].message().id(), ready);
        }
        let (total, ttl, owners): (i64, i64, i64) = store.connection.query_row(
            "SELECT count(*), count(*) FILTER (WHERE dead_letter_reason='ttl_expired'),
             count(lease_owner_application) FROM deliveries WHERE state='dead_lettered' AND subscription_name='audit'",
            [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?))).unwrap();
        assert_eq!(total, (block * budget).min(3 * budget + 1));
        assert_eq!(ttl, total.min(budget + 1));
        assert_eq!(owners, 0);
    }
    let untouched: i64 = store.connection.query_row(
        "SELECT count(*) FROM deliveries WHERE subscription_name='sibling' AND state='available'",
        [], |r| r.get(0)).unwrap();
    assert_eq!(untouched, (3 * RECOVERY_BUDGET + 2) as i64);
}

#[test]
fn retry_policy_is_frozen_per_subscription_and_redrive_gets_current_settings() {
    use crate::broker::{
        retry::RetryPolicy,
        store::history::{Lookup, read},
    };
    let dir = tempfile::tempdir().unwrap();
    let mut store = SqliteMessageStore::open(&dir.path().join("store.db")).unwrap();
    let ns = "demo".parse().unwrap();
    store.create_namespace(&ns).unwrap();
    let target = create_topic(&mut store, &ns, &["mail", "audit"]);
    let mail = subscription_target("mail");
    let audit = subscription_target("audit");
    let once = RetryPolicy::new(1000, 10, 1000, 1).unwrap();
    let ten = RetryPolicy::new(2500, 15, 4000, 10).unwrap();
    store.set_test_retry(&ns, &mail, once);
    store.set_test_retry(&ns, &audit, ten);
    let request = message(target, Bytes::from_static(b"job"));
    let first = created(store.publish(&ns, request.clone()).unwrap());
    store.set_test_retry(&ns, &mail, ten);
    store.set_test_retry(&ns, &audit, once);
    assert!(matches!(
        store.publish(&ns, request).unwrap(),
        PublishOutcome::Existing(_)
    ));
    let mut now = first
        .accepted_at()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let first = receive_at(&mut store, &ns, &mail, now);
    store
        .abandon_with_clock(
            &ConsumerAccess::Trusted,
            &LeaseSettlement::new(ns.clone(), first.id(), first.lease().token()),
            || time(now),
        )
        .unwrap();
    assert_eq!(store.list_dead_letters(&ns, &mail, 1).unwrap().len(), 1);
    let (receipts, _) = store
        .redrive(
            &[delivery_id_to_sql(first.id()).unwrap()],
            true,
            "operator",
            None,
        )
        .unwrap();
    let crate::broker::store::administration::RedriveOutcome::Redriven(copy) = &receipts[0] else {
        panic!("redrive failed")
    };
    let history = serde_json::json!(
        read(
            &mut store.connection,
            "demo",
            Lookup::Delivery(copy.delivery),
        )
        .unwrap()
        .unwrap()
    );
    assert_eq!(
        history["deliveries"][0]["retryPolicy"],
        serde_json::json!(crate::broker::store::retry_policy::RetrySettings::from(ten))
    );
    drop(store);
    let mut store = SqliteMessageStore::open(&dir.path().join("store.db")).unwrap();
    for attempt in 1..=10 {
        let item = receive_at(&mut store, &ns, &audit, now);
        assert_eq!(item.attempt_count().get(), attempt);
        store
            .abandon_with_clock(
                &ConsumerAccess::Trusted,
                &LeaseSettlement::new(ns.clone(), item.id(), item.lease().token()),
                || time(now),
            )
            .unwrap();
        if attempt < 10 {
            now += match attempt {
                1 => 2500,
                2 => 3750,
                _ => 4000,
            };
            assert_empty(&mut store, &ns, &audit, now - 1);
        } else {
            let history = serde_json::json!(
                read(
                    &mut store.connection,
                    "demo",
                    Lookup::Delivery(delivery_id_to_sql(item.id()).unwrap()),
                )
                .unwrap()
                .unwrap()
            );
            let row = &history["deliveries"][0];
            assert_eq!(row["attempts"].as_array().unwrap().len(), 10);
            assert_eq!(row["deadLetterReason"], "max_attempts");
            assert_eq!(
                row["retryPolicy"],
                serde_json::json!(crate::broker::store::retry_policy::RetrySettings::from(ten))
            );
        }
    }
}

#[test]
fn long_retry_respects_ttl_and_does_not_create_an_extra_attempt() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = SqliteMessageStore::open(&dir.path().join("store.db")).unwrap();
    let ns = "demo".parse().unwrap();
    store.create_namespace(&ns).unwrap();
    let (target, queue) = create_queue(&mut store, &ns, "jobs");
    store.set_test_retry(
        &ns,
        &queue,
        crate::broker::retry::RetryPolicy::new(86_400_000, 20, 86_400_000, 10).unwrap(),
    );
    publish_ttl_at(&mut store, &ns, &target, b"job", 1000, 2000);
    let item = receive_at(&mut store, &ns, &queue, 1000);
    store
        .abandon_with_clock(
            &ConsumerAccess::Trusted,
            &LeaseSettlement::new(ns.clone(), item.id(), item.lease().token()),
            || time(1100),
        )
        .unwrap();
    assert_eq!(
        assert_available(&store.connection, item.id(), 1),
        86_401_100
    );
    assert_empty(&mut store, &ns, &queue, 3000);
    assert_dead_letter(
        &store.connection,
        item.id(),
        1,
        DeadLetterReason::TtlExpired,
        3000,
    );
}
