use std::collections::HashSet;

use crate::broker::{
    retry::RetryPolicy,
    security::{ApiKey, ApiKeyIdentity, Principal, authorization::AuthorizationPolicy},
};

use super::*;

fn owner(connection: &Connection, id: DeliveryId) -> Option<String> {
    connection
        .query_row(
            "SELECT lease_owner_application FROM deliveries WHERE id = ?1",
            [delivery_id_to_sql(id).unwrap()],
            |row| row.get(0),
        )
        .unwrap()
}

#[test]
fn delivery_ownership_is_preserved_and_cleared_across_transitions() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = SqliteMessageStore::open(&dir.path().join("spool.db")).unwrap();
    let ns: EntityName = "demo".parse().unwrap();
    store.create_namespace(&ns).unwrap();
    let (target, queue) = create_queue(&mut store, &ns, "jobs");
    let policy = AuthorizationPolicy::parse(
        br#"
        [[applications]]
        namespace = "demo"
        application = "worker-a"
        consume = ["queue:jobs"]
        [[applications]]
        namespace = "demo"
        application = "worker-b"
        consume = ["queue:jobs"]
    "#,
    )
    .unwrap();
    let access = |name: &str| {
        policy
            .consumer_access(
                &Principal::ApiKey(ApiKeyIdentity {
                    namespace: ns.clone(),
                    application: name.parse().unwrap(),
                    key_id: ApiKey::generate().unwrap().id(),
                    expires_at: None,
                }),
                &ns,
            )
            .unwrap()
    };
    let a = access("worker-a");
    let b = access("worker-b");
    let jobs = [
        b"complete".as_slice(),
        b"abandon",
        b"expire",
        b"ttl",
        b"exhausted",
    ]
    .map(|body| publish_queue_at(&mut store, &ns, &target, body, 90_000));
    store.connection.execute(
        "UPDATE messages SET accepted_at_unix_ms = 90000, ttl_ms = 15000, acceptance_expires_at_unix_ms = 105000 WHERE id = ?1",
        [message_id_to_sql(jobs[3].1).unwrap()],
    ).unwrap();
    store
        .connection
        .execute(
            "UPDATE deliveries SET attempt_count = ?1 WHERE id = ?2",
            params![
                i64::from(RetryPolicy::default().max_attempts()) - 1,
                delivery_id_to_sql(jobs[4].0).unwrap()
            ],
        )
        .unwrap();

    assert!(matches!(
        store.receive_batch_with_clock(&a, &"other".parse().unwrap(), &queue, 1, || time(100_000)),
        Err(StoreError::Forbidden)
    ));
    let batch = store
        .receive_batch_with_clock(&a, &ns, &queue, 5, || time(100_000))
        .unwrap();
    assert_eq!(batch.deliveries.len(), 5);
    let mut tokens = HashSet::new();
    for (entry, (id, ..)) in batch.deliveries.iter().zip(&jobs) {
        assert_eq!(entry.id(), *id);
        assert_eq!(owner(&store.connection, *id).as_deref(), Some("worker-a"));
        assert!(tokens.insert(*entry.lease().token().as_bytes()));
    }
    let token = |i: usize| batch.deliveries[i].lease().token();
    #[cfg(all(unix, feature = "amqp"))]
    {
        let owned_by_a = LeaseSettlement::new(ns.clone(), jobs[0].0, token(0));
        let ttl_due = LeaseSettlement::new(ns.clone(), jobs[3].0, token(3));
        assert!(matches!(
            store.release_with_clock(&b, &owned_by_a, || time(101_000)),
            Err(StoreError::LeaseLost)
        ));
        assert!(matches!(
            store.release_with_clock(&a, &ttl_due, || time(105_000)),
            Err(StoreError::LeaseLost)
        ));
    }
    store
        .renew_with_clock(
            &a,
            &LeaseSettlement::new(ns.clone(), jobs[0].0, token(0)),
            || time(101_000),
        )
        .unwrap();
    assert_eq!(
        owner(&store.connection, jobs[0].0).as_deref(),
        Some("worker-a")
    );
    store
        .complete_with_clock(
            &a,
            &LeaseSettlement::new(ns.clone(), jobs[0].0, token(0)),
            || time(102_000),
        )
        .unwrap();
    assert_completed(&store.connection, jobs[0].0, 1);
    assert_eq!(owner(&store.connection, jobs[0].0), None);
    store
        .abandon_with_clock(
            &a,
            &LeaseSettlement::new(ns.clone(), jobs[1].0, token(1)),
            || time(103_000),
        )
        .unwrap();
    assert_available(&store.connection, jobs[1].0, 1);
    assert_eq!(owner(&store.connection, jobs[1].0), None);
    store
        .abandon_with_clock(
            &a,
            &LeaseSettlement::new(ns.clone(), jobs[4].0, token(4)),
            || time(103_000),
        )
        .unwrap();
    assert_eq!(
        delivery_state(&store.connection, jobs[4].0).unwrap().state,
        "dead_lettered"
    );
    assert_eq!(owner(&store.connection, jobs[4].0), None);

    let ttl_due = LeaseSettlement::new(ns.clone(), jobs[3].0, token(3));
    assert!(matches!(
        store.dead_letter_with_clock(&a, &ttl_due, || time(105_000)),
        Err(StoreError::LeaseLost)
    ));
    let retry = store
        .receive_batch_with_clock(&b, &ns, &queue, 1, || time(105_000))
        .unwrap();
    assert_eq!(retry.deliveries[0].id(), jobs[1].0);
    assert_eq!(
        owner(&store.connection, jobs[1].0).as_deref(),
        Some("worker-b")
    );
    assert_eq!(
        delivery_state(&store.connection, jobs[3].0).unwrap().state,
        "dead_lettered"
    );
    assert_eq!(owner(&store.connection, jobs[3].0), None);
    let empty = store
        .receive_batch_with_clock(&b, &ns, &queue, 5, || time(130_000))
        .unwrap();
    assert!(empty.deliveries.is_empty());
    assert_available(&store.connection, jobs[2].0, 1);
    assert_eq!(owner(&store.connection, jobs[2].0), None);

    let (bad, message_id, _) = publish_queue_at(&mut store, &ns, &target, b"invalid", 133_000);
    store
        .connection
        .execute(
            "UPDATE messages SET subject = 'work..invalid' WHERE id = ?1",
            [message_id_to_sql(message_id).unwrap()],
        )
        .unwrap();
    assert!(matches!(
        store.receive_batch_with_clock(&b, &ns, &queue, 5, || time(134_000)),
        Err(StoreError::InvalidStoredData {
            field: "subject",
            ..
        })
    ));
    for (id, attempts) in [(jobs[2].0, 1), (bad, 0)] {
        assert_available(&store.connection, id, attempts);
        assert_eq!(owner(&store.connection, id), None);
    }
}
