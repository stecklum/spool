use crate::broker::security::authorization::ConsumerAccess;
use std::time::Duration;

use bytes::Bytes;
use rusqlite::ErrorCode;
use tokio::time::timeout;

use crate::broker::{
    delivery::{DeliveryTarget, LeaseSettlement},
    message::PublishTarget,
    resource::EntityKey,
};

use super::super::{
    actor::start_message_store,
    tests::{message, subscription},
};
use super::*;

#[test]
fn store_enforces_registered_namespace_invariants() {
    let directory = tempfile::tempdir().unwrap();
    let mut store = SqliteMessageStore::open(&directory.path().join("spool.db")).unwrap();
    let namespace = "demo".parse().unwrap();
    assert_eq!(
        store.list_namespaces(None, 50).unwrap(),
        Page::new(vec![], None)
    );
    assert!(matches!(
        store.get_namespace(&namespace),
        Err(StoreError::NamespaceNotFound)
    ));
    store.create_namespace(&namespace).unwrap();
    assert_eq!(store.get_namespace(&namespace).unwrap(), namespace);
    assert!(matches!(
        store.create_namespace(&namespace),
        Err(StoreError::NamespaceAlreadyExists)
    ));

    store.connection.execute_batch(
        "INSERT INTO queues VALUES ('demo', 'jobs');
         INSERT INTO topics VALUES ('demo', 'events');
         INSERT INTO messages (
            namespace, target_kind, target_name, subject, content_type, payload, headers_json, accepted_at_unix_ms
         ) VALUES ('demo', 'queue', 'jobs', 'work.started', 'text/plain', X'00', '[]', 1000);",
    ).unwrap();

    let assert_constraint = |sql, expected| {
        let error = store.connection.execute(sql, []).unwrap_err();
        assert_eq!(
            error.sqlite_error_code(),
            Some(ErrorCode::ConstraintViolation)
        );
        assert_eq!(error.to_string(), expected);
    };
    for sql in [
        "INSERT INTO queues VALUES ('missing', 'jobs')",
        "INSERT INTO topics VALUES ('missing', 'events')",
        "INSERT INTO messages (
            namespace, target_kind, target_name, subject, content_type, payload, headers_json, accepted_at_unix_ms
         ) VALUES ('missing', 'queue', 'jobs', 'work.started', 'text/plain', X'00', '[]', 1000)",
        "UPDATE queues SET namespace = 'missing' WHERE namespace = 'demo'",
        "UPDATE topics SET namespace = 'missing' WHERE namespace = 'demo'",
        "UPDATE messages SET namespace = 'missing' WHERE namespace = 'demo'",
    ] {
        assert_constraint(sql, "namespace does not exist");
    }
    assert_constraint(
        "DELETE FROM namespaces WHERE name = 'demo'",
        "namespace deletion is not supported",
    );
    assert_constraint(
        "UPDATE namespaces SET name = 'renamed' WHERE name = 'demo'",
        "namespace rename is not supported",
    );
}

#[test]
fn broker_operations_require_existing_namespace() {
    let directory = tempfile::tempdir().unwrap();
    let mut store = SqliteMessageStore::open(&directory.path().join("spool.db")).unwrap();
    let namespace: EntityName = "demo".parse().unwrap();
    let other: EntityName = "other".parse().unwrap();
    let missing: EntityName = "missing".parse().unwrap();
    let jobs: EntityName = "jobs".parse().unwrap();
    let events: EntityName = "events".parse().unwrap();
    let queue = PublishTarget::Queue(jobs.clone());
    let topic = PublishTarget::Topic(events.clone());
    let target = DeliveryTarget::Queue(jobs);
    let submission = || message(queue.clone(), Bytes::from_static(b"demo"));
    for resource in [&queue, &topic] {
        assert!(matches!(
            store.create_entity(&EntityKey::new(missing.clone(), resource.clone())),
            Err(StoreError::NamespaceNotFound)
        ));
    }
    assert!(matches!(
        store.insert_message(&missing, submission()),
        Err(StoreError::NamespaceNotFound)
    ));
    assert!(matches!(
        store.create_subscription(&subscription("missing", "events", "audit", &["work.*"])),
        Err(StoreError::NamespaceNotFound)
    ));
    assert!(matches!(
        store.list_subscriptions(&missing, &events),
        Err(StoreError::NamespaceNotFound)
    ));
    assert!(matches!(
        store.publish(&missing, submission()),
        Err(StoreError::NamespaceNotFound)
    ));
    assert!(matches!(
        store.receive_batch(&ConsumerAccess::Trusted, &missing, &target, 1),
        Err(StoreError::NamespaceNotFound)
    ));
    assert!(matches!(
        store.list_dead_letters(&missing, &target, 1),
        Err(StoreError::NamespaceNotFound)
    ));
    for namespace in [&namespace, &other] {
        store.create_namespace(namespace).unwrap();
    }
    assert!(matches!(
        store.create_subscription(&subscription("demo", "events", "audit", &["work.*"])),
        Err(StoreError::TopicNotFound)
    ));
    assert!(matches!(
        store.list_subscriptions(&namespace, &events),
        Err(StoreError::TopicNotFound)
    ));
    assert!(matches!(
        store.publish(&namespace, submission()),
        Err(StoreError::TargetNotFound)
    ));
    assert!(matches!(
        store.publish(&namespace, message(topic, Bytes::new())),
        Err(StoreError::TargetNotFound)
    ));
    assert!(matches!(
        store.receive_batch(&ConsumerAccess::Trusted, &namespace, &target, 1),
        Err(StoreError::TargetNotFound)
    ));
    assert!(matches!(
        store.list_dead_letters(&namespace, &target, 1),
        Err(StoreError::TargetNotFound)
    ));

    store
        .create_entity(&EntityKey::new(namespace.clone(), queue.clone()))
        .unwrap();
    store
        .create_entity(&EntityKey::new(other.clone(), queue.clone()))
        .unwrap();
    store.publish(&namespace, submission()).unwrap();
    assert!(
        store
            .receive_batch(&ConsumerAccess::Trusted, &other, &target, 1)
            .unwrap()
            .is_empty()
    );
    store
        .publish(&other, message(queue.clone(), Bytes::from_static(b"other")))
        .unwrap();
    let delivery = store.receive(&namespace, &target).unwrap().unwrap();
    assert_eq!(delivery.message().message().payload().as_ref(), b"demo");
    let other_delivery = store.receive(&other, &target).unwrap().unwrap();
    assert_eq!(
        other_delivery.message().message().payload().as_ref(),
        b"other"
    );
    let id = delivery.id();
    let token = delivery.lease().token();
    for wrong in [&missing, &other] {
        assert!(matches!(
            store.complete(
                &ConsumerAccess::Trusted,
                &LeaseSettlement::new(wrong.clone(), id, token)
            ),
            Err(StoreError::LeaseLost)
        ));
        assert!(matches!(
            store.renew(
                &ConsumerAccess::Trusted,
                &LeaseSettlement::new(wrong.clone(), id, token)
            ),
            Err(StoreError::LeaseLost)
        ));
        assert!(matches!(
            store.abandon(
                &ConsumerAccess::Trusted,
                &LeaseSettlement::new(wrong.clone(), id, token)
            ),
            Err(StoreError::LeaseLost)
        ));
    }
    store
        .complete(
            &ConsumerAccess::Trusted,
            &LeaseSettlement::new(namespace.clone(), id, token),
        )
        .unwrap();
}

fn assert_page(page: Page<EntityName>, items: &[&str], next_after: Option<&str>) {
    let (actual, cursor) = page.into_parts();
    assert_eq!(
        actual.iter().map(EntityName::as_str).collect::<Vec<_>>(),
        items
    );
    assert_eq!(cursor.as_ref().map(EntityName::as_str), next_after);
}

#[test]
fn administrative_queries_use_bounded_keyset_pagination() {
    let directory = tempfile::tempdir().unwrap();
    let mut store = SqliteMessageStore::open(&directory.path().join("spool.db")).unwrap();
    let demo = "demo".parse().unwrap();
    let after_billing = "billing".parse().unwrap();
    let after_quantabudget = "quantabudget".parse().unwrap();
    let between = "carol".parse().unwrap();
    let past_end = "z".parse().unwrap();
    assert_page(store.list_namespaces(None, 2).unwrap(), &[], None);
    let names = ["veyra", "demo", "billing", "quantabudget", "analytics"];
    for name in names {
        store.create_namespace(&name.parse().unwrap()).unwrap();
    }
    assert_page(
        store.list_namespaces(None, 2).unwrap(),
        &["analytics", "billing"],
        Some("billing"),
    );
    assert_page(
        store.list_namespaces(Some(&after_billing), 2).unwrap(),
        &["demo", "quantabudget"],
        Some("quantabudget"),
    );
    assert_page(
        store.list_namespaces(Some(&after_quantabudget), 2).unwrap(),
        &["veyra"],
        None,
    );
    assert_page(
        store.list_namespaces(Some(&between), 3).unwrap(),
        &["demo", "quantabudget", "veyra"],
        None,
    );
    assert_page(
        store.list_namespaces(Some(&past_end), 2).unwrap(),
        &[],
        None,
    );
    for limit in [0, 101] {
        assert!(matches!(
            store.list_namespaces(None, limit),
            Err(StoreError::InvalidPageLimit)
        ));
    }

    let other: EntityName = "veyra".parse().unwrap();
    for (build_target, list) in [
        (
            PublishTarget::Queue as fn(EntityName) -> PublishTarget,
            SqliteMessageStore::list_queues
                as fn(
                    &mut SqliteMessageStore,
                    &EntityName,
                    Option<&EntityName>,
                    usize,
                ) -> Result<Page<EntityName>, StoreError>,
        ),
        (PublishTarget::Topic, SqliteMessageStore::list_topics),
    ] {
        assert_page(list(&mut store, &demo, None, 2).unwrap(), &[], None);
        assert!(matches!(
            list(&mut store, &past_end, None, 2),
            Err(StoreError::NamespaceNotFound)
        ));
        for name in names {
            store
                .create_entity(&EntityKey::new(
                    demo.clone(),
                    build_target(name.parse().unwrap()),
                ))
                .unwrap();
        }
        store
            .create_entity(&EntityKey::new(
                other.clone(),
                build_target(after_billing.clone()),
            ))
            .unwrap();
        store
            .create_entity(&EntityKey::new(
                other.clone(),
                build_target(past_end.clone()),
            ))
            .unwrap();
        assert_page(
            list(&mut store, &demo, None, 2).unwrap(),
            &["analytics", "billing"],
            Some("billing"),
        );
        assert_page(
            list(&mut store, &demo, Some(&after_billing), 2).unwrap(),
            &["demo", "quantabudget"],
            Some("quantabudget"),
        );
        assert_page(
            list(&mut store, &demo, Some(&after_quantabudget), 2).unwrap(),
            &["veyra"],
            None,
        );
        assert_page(
            list(&mut store, &demo, Some(&between), 3).unwrap(),
            &["demo", "quantabudget", "veyra"],
            None,
        );
        assert_page(
            list(&mut store, &demo, Some(&past_end), 2).unwrap(),
            &[],
            None,
        );
        assert_page(
            list(&mut store, &other, None, 2).unwrap(),
            &["billing", "z"],
            None,
        );
        for limit in [0, 101] {
            assert!(matches!(
                list(&mut store, &demo, None, limit),
                Err(StoreError::InvalidPageLimit)
            ));
        }
    }
}

#[tokio::test]
async fn message_store_actor_serializes_namespace_creation() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("spool.db");
    let namespace: EntityName = "demo".parse().unwrap();
    let (store, worker) = start_message_store(path.clone()).await.unwrap();
    let other = store.clone();
    let third = store.clone();
    let (first, second, third_result) = tokio::join!(
        store.create_namespace(namespace.clone()),
        other.create_namespace(namespace.clone()),
        third.create_namespace(namespace.clone()),
    );
    let mut created = 0;
    for result in [first, second, third_result] {
        match result {
            Ok(()) => created += 1,
            Err(StoreError::NamespaceAlreadyExists) => {}
            Err(error) => panic!("unexpected namespace creation result: {error}"),
        }
    }
    assert_eq!(created, 1);
    assert_page(
        store.list_namespaces(None, 10).await.unwrap(),
        &["demo"],
        None,
    );
    assert_eq!(
        store.get_namespace(namespace.clone()).await.unwrap(),
        namespace
    );
    drop((store, other, third));
    timeout(Duration::from_secs(5), worker.join())
        .await
        .unwrap()
        .unwrap();
    let reopened = SqliteMessageStore::open(&path).unwrap();
    assert_page(reopened.list_namespaces(None, 10).unwrap(), &["demo"], None);
}
