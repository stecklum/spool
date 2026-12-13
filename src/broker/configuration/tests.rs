use super::*;
use crate::broker::store::administration::ResourceKind;
use crate::broker::{
    message::PublishTarget, resource::EntityKey, store::actor::start_message_store,
};

#[test]
fn managed_configuration_ignores_inactive_authentication_references() {
    let queue = Resource {
        kind: ResourceKind::Queue,
        namespace: "demo".parse().unwrap(),
        name: "jobs".parse().unwrap(),
        topic: None,
    };
    let mut document = Document {
        authorization_toml: r#"
[[applications]]
namespace = "demo"
publish = ["queue:jobs"]
"#
        .into(),
        ..Document::default()
    };
    assert!(document.references(&queue, false, None));
    assert!(!document.references(&queue, true, None));

    document.monitoring_toml = r#"
[[targets]]
namespace = "demo"
target = "queue:jobs"
"#
    .into();
    assert!(document.references(&queue, true, None));
}

#[tokio::test]
async fn deployment_monitoring_takes_precedence_after_restart() {
    use crate::broker::store::statistics::sample;
    use tokio_util::sync::CancellationToken;

    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("spool.db");
    let (store, worker) = start_message_store(database.clone()).await.unwrap();
    let original = Configuration::start_with_access(None, store.clone(), Vec::new(), true, None)
        .await
        .unwrap();
    assert!(original.active.borrow().monitoring.is_none());
    let saved = stored(&database).unwrap().unwrap();
    drop(original);
    let file = r#"[[targets]]
namespace = "demo"
target = "queue:jobs"
"#;
    let configured = Configuration::start_with_access(
        Some(saved),
        store.clone(),
        Vec::new(),
        true,
        Some(Arc::from(file)),
    )
    .await
    .unwrap();
    let targets = configured.active.borrow().monitoring.clone().unwrap();
    assert_eq!(configured.monitoring_file(), Some(file));
    assert!(matches!(
        sample(&database, &targets, CancellationToken::new()),
        Err(StoreError::NamespaceNotFound)
    ));

    let namespace = "demo"
        .parse::<crate::broker::message::EntityName>()
        .unwrap();
    let queue = "jobs".parse().unwrap();
    store.create_namespace(namespace.clone()).await.unwrap();
    store
        .create_entity(EntityKey::new(namespace, PublishTarget::Queue(queue)))
        .await
        .unwrap();
    assert_eq!(
        sample(&database, &targets, CancellationToken::new())
            .unwrap()
            .1
            .len(),
        1
    );
    assert_eq!(
        configured
            .validate(&Document::default())
            .await
            .unwrap()
            .monitoring,
        Some(targets)
    );
    assert!(
        stored(&database)
            .unwrap()
            .unwrap()
            .1
            .monitoring_toml
            .is_empty()
    );

    drop(configured);
    drop(store);
    worker.join().await.unwrap();
}
