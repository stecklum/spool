use axum::{
    body::Body,
    http::{Request, StatusCode},
};
use opentelemetry::{metrics::MeterProvider, trace::TracerProvider};
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;
use tracing::instrument::WithSubscriber;
use tracing_subscriber::prelude::*;

use crate::broker::{
    api, health::Health, message::MessageTtl, metrics::BrokerMetrics, operations::Statistics,
    security::authorization::AuthorizationPolicy,
};

use super::super::super::tests::message_with_key;
use super::*;

const TOKEN: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

fn router(store: MessageStoreHandle, shutdown: CancellationToken, health: Health) -> axum::Router {
    let token = TOKEN.parse().unwrap();
    api::router(
        store,
        token,
        shutdown,
        None,
        AuthorizationPolicy::default(),
        health,
        Statistics::default(),
    )
}

fn readiness_probe() -> Request<Body> {
    Request::builder()
        .uri("/readyz")
        .body(Body::empty())
        .unwrap()
}

#[tokio::test(start_paused = true)]
async fn broker_readiness_tracks_storage_and_shutdown() {
    let (sender, mut receiver) = mpsc::channel(1);
    let store = MessageStoreHandle {
        retention_enabled: Arc::default(),
        sender,
        availability: Arc::new(Waiters::default()),
        access_guard: None,
    };
    let health = Health::default();
    let shutdown = CancellationToken::new();
    let app = router(store.clone(), shutdown.clone(), health.clone());
    let check = || async {
        app.clone()
            .oneshot(readiness_probe())
            .await
            .unwrap()
            .status()
    };
    assert_eq!(check().await, StatusCode::SERVICE_UNAVAILABLE);

    let monitor = tokio::spawn(health.monitor(store.clone(), shutdown.clone()));
    let next = |queued: QueuedCommand| match queued.command {
        MessageStoreCommand::HealthCheck { response } => response,
        _ => panic!("expected a probe"),
    };
    next(receiver.recv().await.unwrap()).send(Ok(())).unwrap();
    tokio::task::yield_now().await;
    assert_eq!(check().await, StatusCode::OK);

    let (sentinel, _) = oneshot::channel();
    assert!(
        store
            .sender
            .try_send(QueuedCommand::new(MessageStoreCommand::HealthCheck {
                response: sentinel
            }))
            .is_ok()
    );
    tokio::time::advance(Duration::from_secs(1)).await;
    tokio::task::yield_now().await;
    assert_eq!(receiver.len(), 1);
    receiver
        .try_recv()
        .unwrap_or_else(|_| panic!("sentinel disappeared"));
    let pending = next(receiver.recv().await.unwrap());
    tokio::time::advance(Duration::from_secs(2)).await;
    assert_eq!(check().await, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(receiver.len(), 0);
    pending
        .send(Err(StoreError::Read(rusqlite::Error::InvalidQuery)))
        .unwrap();
    tokio::task::yield_now().await;
    assert_eq!(check().await, StatusCode::SERVICE_UNAVAILABLE);
    next(receiver.recv().await.unwrap()).send(Ok(())).unwrap();
    tokio::task::yield_now().await;
    assert_eq!(check().await, StatusCode::OK);

    drop(receiver);
    tokio::time::advance(Duration::from_secs(1)).await;
    tokio::task::yield_now().await;
    assert_eq!(check().await, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        app.clone()
            .oneshot(
                Request::builder()
                    .uri("/livez")
                    .body(Body::empty())
                    .unwrap()
            )
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    shutdown.cancel();
    monitor.await.unwrap();
    assert_eq!(check().await, StatusCode::SERVICE_UNAVAILABLE);

    let dir = tempfile::tempdir().unwrap();
    let (store, worker) = start_message_store(dir.path().join("empty.db"))
        .await
        .unwrap();
    assert!(matches!(store.check_health().await, Some(Ok(()))));
    drop(store);
    worker.join().await.unwrap();
}

#[cfg(all(unix, feature = "amqp"))]
#[tokio::test]
async fn amqp_publish_receipt_commands_enforce_access_and_report_storage_operations() {
    use crate::broker::security::{OAuth2Identity, Principal};
    use opentelemetry::KeyValue;
    use opentelemetry_sdk::metrics::{
        InMemoryMetricExporter, SdkMeterProvider,
        data::{AggregatedMetrics, MetricData},
    };

    let exporter = InMemoryMetricExporter::default();
    let provider = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();
    let metrics = BrokerMetrics::new(&provider.meter("spool.broker"));
    let dir = tempfile::tempdir().unwrap();
    let (store, worker) = start_message_store_with(
        dir.path().join("spool.db"),
        false,
        move |mut store, receiver, availability| {
            store.metrics = metrics;
            run_commands(store, receiver, availability);
        },
    )
    .await
    .unwrap();
    let namespace: EntityName = "demo".parse().unwrap();
    let target = PublishTarget::Queue("jobs".parse().unwrap());
    store.create_namespace(namespace.clone()).await.unwrap();
    store
        .create_entity(EntityKey::new(namespace.clone(), target.clone()))
        .await
        .unwrap();
    let identity = Principal::OAuth2(OAuth2Identity {
        issuer: "https://issuer.example/".to_owned(),
        subject: "publisher".to_owned(),
        client_id: "publisher".to_owned(),
        namespace,
        application: "publisher".parse().unwrap(),
    })
    .application_identity()
    .unwrap();
    let snapshot = Arc::new(Snapshot::empty());
    let (_revision, revisions) = watch::channel(Arc::clone(&snapshot));
    let expired = store.with_access_guard(Some(AccessGuard::new(
        revisions,
        snapshot,
        None,
        Some(SystemTime::UNIX_EPOCH),
    )));
    let receipt_id = Uuid::new_v4();
    let message = || message_with_key(target.clone(), Bytes::from_static(b"job"), None);
    assert!(matches!(
        expired
            .publish_with_receipt(identity.clone(), message(), receipt_id)
            .await,
        Err(StoreError::CredentialInvalid)
    ));
    let published = store
        .publish_with_receipt(identity.clone(), message(), receipt_id)
        .await
        .unwrap();
    assert!(matches!(published, PublishOutcome::Created(_)));
    assert!(matches!(
        expired
            .read_publish_receipt(identity.clone(), receipt_id)
            .await,
        Err(StoreError::CredentialInvalid)
    ));
    assert_eq!(
        store
            .read_publish_receipt(identity, receipt_id)
            .await
            .unwrap(),
        Some((target, published))
    );
    drop(expired);
    drop(store);
    worker.join().await.unwrap();

    provider.force_flush().unwrap();
    let exported = exporter.get_finished_metrics().unwrap();
    for metric_name in ["duration", "queue_wait"] {
        let name = format!("spool.broker.storage.command.{metric_name}");
        let metric = exported
            .iter()
            .flat_map(|resource| resource.scope_metrics())
            .flat_map(|scope| scope.metrics())
            .find(|metric| metric.name() == name)
            .unwrap();
        let AggregatedMetrics::F64(MetricData::Histogram(histogram)) = metric.data() else {
            panic!("expected histogram for {name}");
        };
        for operation in ["publish_amqp_with_receipt", "read_amqp_publish_receipt"] {
            let attribute = KeyValue::new("operation", operation);
            let point = histogram
                .data_points()
                .find(|point| point.attributes().any(|value| value == &attribute))
                .unwrap();
            assert_eq!(point.count(), 2);
        }
    }
}

#[test]
fn broker_metrics_record_committed_transitions_only() {
    use opentelemetry_sdk::metrics::{
        InMemoryMetricExporter, SdkMeterProvider,
        data::{AggregatedMetrics, MetricData},
    };

    let exporter = InMemoryMetricExporter::default();
    let provider = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();
    let meter = provider.meter("spool.broker");
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("spool.db");
    let mut store = SqliteMessageStore::open(&path).unwrap();
    store.metrics = BrokerMetrics::new(&meter);
    let namespace: EntityName = "demo".parse().unwrap();
    let target = PublishTarget::Queue("jobs".parse().unwrap());
    let delivery_target = DeliveryTarget::Queue("jobs".parse().unwrap());
    store.create_namespace(&namespace).unwrap();
    store
        .create_entity(&EntityKey::new(namespace.clone(), target.clone()))
        .unwrap();
    store.set_test_retry(
        &namespace,
        &delivery_target,
        crate::broker::retry::RetryPolicy::new(1500, 15, 8000, 5).unwrap(),
    );
    let message = |payload: &'static [u8], key| {
        message_with_key(target.clone(), Bytes::from_static(payload), key)
    };
    store
        .publish(&namespace, message(b"stable", Some("dedup")))
        .unwrap();
    store
        .publish(&namespace, message(b"stable", Some("dedup")))
        .unwrap();
    for _ in 0..2 {
        store.publish(&namespace, message(b"work", None)).unwrap();
    }
    let ttl = MessageTtl::try_from(1000).unwrap();
    store
        .publish(&namespace, message(b"ttl", None).with_ttl(ttl))
        .unwrap();
    store.connection.execute_batch(
        "UPDATE messages SET accepted_at_unix_ms=0, acceptance_expires_at_unix_ms=1000 WHERE ttl_ms IS NOT NULL;
         CREATE TEMP TRIGGER fail_publish BEFORE INSERT ON deliveries
             WHEN (SELECT payload FROM messages WHERE id=NEW.message_id)=X'6661696c'
             BEGIN SELECT RAISE(ABORT, 'test publish failure'); END;
         CREATE TEMP TRIGGER fail_reserve BEFORE UPDATE OF state ON deliveries
             WHEN NEW.state='leased' BEGIN SELECT RAISE(ABORT, 'test receive failure'); END;"
    ).unwrap();
    for (payload, key, storage_failure) in [
        (b"fail" as &[u8], None, true),
        (b"conflicting duplicate", Some("dedup"), false),
    ] {
        let (response, mut result) = oneshot::channel();
        run_command(
            &mut store,
            &Waiters::default(),
            MessageStoreCommand::Publish(PublishCommand {
                namespace: namespace.clone(),
                message: Box::new(message(payload, key)),
                response,
            }),
            None,
        );
        let error = result.try_recv().unwrap().unwrap_err();
        assert_eq!(error.diagnostic_reason().is_some(), storage_failure);
    }
    let access = ConsumerAccess::Trusted;
    assert!(
        store
            .receive_batch(&access, &namespace, &delivery_target, 3)
            .is_err()
    );
    assert_eq!(
        store
            .connection
            .query_row(
                "SELECT state FROM deliveries WHERE message_expires_at_unix_ms=1000",
                [],
                |row| row.get::<_, String>(0)
            )
            .unwrap(),
        "available"
    );
    store
        .connection
        .execute_batch("DROP TRIGGER fail_reserve")
        .unwrap();
    let batch = store
        .receive_batch(&access, &namespace, &delivery_target, 3)
        .unwrap();
    assert_eq!(batch.len(), 3);
    let mut settlements = batch
        .iter()
        .map(|item| LeaseSettlement::new(namespace.clone(), item.id(), item.lease().token()))
        .collect::<Vec<_>>();
    let valid = LeaseSettlement::new(namespace.clone(), batch[1].id(), batch[1].lease().token());
    settlements[1].token = crate::broker::delivery::LeaseToken::generate();
    store.connection.execute_batch(&format!(
        "CREATE TEMP TRIGGER fail_settlement BEFORE UPDATE OF state ON deliveries
         WHEN NEW.state='completed' AND OLD.id={} BEGIN SELECT RAISE(ABORT, 'test batch failure'); END;",
        batch[2].id().as_u64())).unwrap();
    assert!(
        store
            .complete_batch(&access, &namespace, &settlements)
            .is_err()
    );
    store
        .connection
        .execute_batch("DROP TRIGGER fail_settlement")
        .unwrap();
    assert_eq!(
        store
            .complete_batch(&access, &namespace, &settlements)
            .unwrap()
            .results
            .len(),
        3
    );
    store.renew(&access, &valid).unwrap();
    store.abandon(&access, &valid).unwrap();

    store
        .publish(&namespace, message(b"permanent", None))
        .unwrap();
    let delivery = store
        .receive(&namespace, &delivery_target)
        .unwrap()
        .unwrap();
    let lease = LeaseSettlement::new(namespace.clone(), delivery.id(), delivery.lease().token());
    store.connection.execute_batch(
        "CREATE TEMP TRIGGER fail_rejection BEFORE UPDATE ON delivery_attempts
         WHEN NEW.failure='consumer_rejected' BEGIN SELECT RAISE(ABORT, 'history write failure'); END;"
    ).unwrap();
    assert!(matches!(
        store.dead_letter(&access, &lease),
        Err(StoreError::DeadLetter(_))
    ));
    store
        .connection
        .execute_batch("DROP TRIGGER fail_rejection")
        .unwrap();
    // The failed history write must also roll back the lease transition.
    store.dead_letter(&access, &lease).unwrap();
    assert!(matches!(
        store.dead_letter(&access, &lease),
        Err(StoreError::LeaseLost)
    ));

    let (sender, receiver) = mpsc::channel(1);
    let (response, result) = oneshot::channel();
    drop(result);
    assert!(
        sender
            .try_send(QueuedCommand::new(MessageStoreCommand::Publish(
                PublishCommand {
                    namespace,
                    message: Box::new(message(b"lost response", None)),
                    response,
                }
            )))
            .is_ok()
    );
    drop(sender);
    run_commands(store, receiver, &Waiters::default());

    provider.force_flush().unwrap();
    let exported = exporter.get_finished_metrics().unwrap();
    for (suffix, expected) in [
        ("messages.created", 6),
        ("messages.deduplicated", 1),
        ("deliveries.created", 6),
        ("deliveries.received", 4),
        ("deliveries.completed", 2),
        ("deliveries.lease_lost", 2),
        ("deliveries.renewed", 1),
        ("deliveries.abandoned", 1),
        ("deliveries.dead_lettered", 2),
        ("deliveries.retries_scheduled", 1),
        ("storage.command.failures", 1),
    ] {
        let name = format!("spool.broker.{suffix}");
        let metric = exported
            .iter()
            .flat_map(|r| r.scope_metrics())
            .flat_map(|s| s.metrics())
            .find(|m| m.name() == name)
            .unwrap_or_else(|| panic!("missing {name}"));
        let AggregatedMetrics::U64(MetricData::Sum(sum)) = metric.data() else {
            panic!("expected counter {name}")
        };
        let points: Vec<_> = sum.data_points().collect();
        if suffix == "deliveries.dead_lettered" {
            assert_eq!(points.len(), 2);
            assert_eq!(
                points.iter().map(|point| point.value()).sum::<u64>(),
                expected
            );
            for reason in ["ttl_expired", "consumer_rejected"] {
                let attribute = opentelemetry::KeyValue::new("reason", reason);
                assert!(
                    points
                        .iter()
                        .any(|point| point.value() == 1 && point.attributes().eq([&attribute]))
                );
            }
            continue;
        }
        assert_eq!(points.len(), 1, "{name}");
        assert_eq!(points[0].value(), expected, "{name}");
        let keys: Vec<_> = points[0]
            .attributes()
            .map(|attribute| attribute.key.as_str())
            .collect();
        match suffix {
            "storage.command.failures" => {
                let attributes = points[0]
                    .attributes()
                    .map(|attribute| (attribute.key.as_str(), attribute.value.as_str()))
                    .collect::<std::collections::BTreeMap<_, _>>();
                assert_eq!(attributes["operation"], "publish");
                assert_eq!(attributes["reason"], "sqlite");
            }
            _ => assert!(keys.is_empty(), "{name}: {keys:?}"),
        }
    }
    let delay = exported
        .iter()
        .flat_map(|r| r.scope_metrics())
        .flat_map(|s| s.metrics())
        .find(|m| m.name() == "spool.broker.deliveries.retry_delay")
        .unwrap();
    let AggregatedMetrics::F64(MetricData::Histogram(delays)) = delay.data() else {
        panic!("expected retry delay histogram")
    };
    let points = delays.data_points().collect::<Vec<_>>();
    assert_eq!(points.len(), 1);
    assert_eq!(points[0].count(), 1);
    assert_eq!(points[0].sum(), 1.5);
    let labels = points[0]
        .attributes()
        .map(|pair| (pair.key.as_str(), pair.value.as_str()))
        .collect::<std::collections::BTreeMap<_, _>>();
    assert_eq!(labels.len(), 2);
    assert_eq!(labels["reason"], "abandoned");
    assert_eq!(labels["target_kind"], "queue");
    provider.shutdown().unwrap();
}

#[tokio::test]
async fn broker_traces_preserve_context_across_actor_boundary() {
    use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    let dispatch = tracing_subscriber::registry()
        .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("spool")));
    let dir = tempfile::tempdir().unwrap();
    let (store, worker) = start_message_store(dir.path().join("spool.db"))
        .await
        .unwrap();
    let namespace: EntityName = "demo".parse().unwrap();
    store.create_namespace(namespace.clone()).await.unwrap();
    store
        .create_entity(EntityKey::new(
            namespace,
            PublishTarget::Queue("jobs".parse().unwrap()),
        ))
        .await
        .unwrap();
    let request = Request::builder().method("POST").uri("/v1/namespaces/demo/publish")
        .header("authorization", format!("Bearer {TOKEN}")).header("content-type", "application/json")
        .body(Body::from(r#"{"target":{"kind":"queue","name":"jobs"},"subject":"jobs.created","contentType":"text/plain","payloadBase64":"YQ=="}"#)).unwrap();
    let app = router(store, CancellationToken::new(), Health::default());
    let response = app
        .oneshot(request)
        .with_subscriber(dispatch)
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CREATED);
    worker.join().await.unwrap();
    provider.force_flush().unwrap();
    let spans = exporter.get_finished_spans().unwrap();
    let span = |name| spans.iter().find(|span| span.name == name).unwrap();
    let http = span("spool.broker.http_request");
    for name in ["spool.broker.authenticate", "spool.broker.storage.command"] {
        let child = span(name);
        assert_eq!(child.parent_span_id, http.span_context.span_id());
        assert_eq!(child.span_context.trace_id(), http.span_context.trace_id());
    }
    provider.shutdown().unwrap();
}

#[tokio::test]
async fn broker_records_receive_outcomes_without_tracing_the_poll_wait() {
    use opentelemetry::{KeyValue, trace::Status};
    use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};

    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    let dispatch = tracing::Dispatch::new(
        tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("spool"))),
    );
    // Keep a second dispatcher registered so parallel tests without a subscriber
    // cannot cache these span callsites as disabled for this dispatcher.
    // https://github.com/tokio-rs/tracing/issues/3611
    let _unused_dispatch = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let dir = tempfile::tempdir().unwrap();
    let (store, worker) = start_message_store(dir.path().join("spool.db"))
        .await
        .unwrap();
    let namespace: EntityName = "demo".parse().unwrap();
    let target = PublishTarget::Queue("jobs".parse().unwrap());
    store.create_namespace(namespace.clone()).await.unwrap();
    store
        .create_entity(EntityKey::new(namespace.clone(), target.clone()))
        .await
        .unwrap();
    let app = router(store.clone(), CancellationToken::new(), Health::default());
    let receive = |token: &str| {
        Request::builder()
            .method("POST")
            .uri("/v1/namespaces/demo/receive")
            .header("authorization", format!("Bearer {token}"))
            .header("content-type", "application/json")
            .body(Body::from(
                r#"{"target":{"kind":"queue","name":"jobs"},"waitMs":50}"#,
            ))
            .unwrap()
    };

    let idle = app
        .clone()
        .oneshot(receive(TOKEN))
        .with_subscriber(dispatch.clone())
        .await
        .unwrap();
    assert_eq!(idle.status(), StatusCode::OK);
    assert!(
        !exporter
            .get_finished_spans()
            .unwrap()
            .iter()
            .any(|span| span.name.starts_with("spool.broker.receive")
                || span.name == "spool.broker.http_request")
    );

    store
        .publish(
            namespace,
            message_with_key(target, bytes::Bytes::from_static(b"job"), None),
        )
        .await
        .unwrap();
    let delivered = app
        .clone()
        .oneshot(receive(TOKEN))
        .with_subscriber(dispatch.clone())
        .await
        .unwrap();
    assert_eq!(delivered.status(), StatusCode::OK);
    let denied = app
        .oneshot(receive("invalid"))
        .with_subscriber(dispatch)
        .await
        .unwrap();
    assert_eq!(denied.status(), StatusCode::UNAUTHORIZED);
    drop(store);
    worker.join().await.unwrap();

    let spans = exporter.get_finished_spans().unwrap();
    assert!(
        !spans
            .iter()
            .any(|span| span.name == "spool.broker.http_request")
    );
    let outcomes: Vec<_> = spans
        .iter()
        .filter(|span| span.name == "spool.broker.receive.result")
        .collect();
    assert_eq!(outcomes.len(), 2);
    assert!(outcomes.iter().any(|span| {
        span.attributes
            .contains(&KeyValue::new("deliveries", 1_i64))
    }));
    assert!(
        outcomes
            .iter()
            .any(|span| matches!(span.status, Status::Error { .. }))
    );
    provider.shutdown().unwrap();
}

#[tokio::test(start_paused = true)]
async fn retention_worker_skips_pressure_and_cancels_one_outstanding_tick() {
    let (sender, mut receiver) = mpsc::channel(2);
    let store = MessageStoreHandle {
        sender: sender.clone(),
        retention_enabled: Arc::new(std::sync::atomic::AtomicU64::new(1)),
        availability: Arc::new(Waiters::default()),
        access_guard: None,
    };
    let permit = sender.try_reserve().unwrap();
    assert!(store.retention_tick().await.is_none());
    assert!(receiver.is_empty());
    drop(permit);
    let stop = CancellationToken::new();
    let task = tokio::spawn(crate::broker::runtime::retention_worker(
        store,
        stop.clone(),
    ));
    let MessageStoreCommand::RetentionTick { response } = receiver.recv().await.unwrap().command
    else {
        panic!("expected retention tick")
    };
    let permit = sender.try_reserve().unwrap();
    response.send(Err(StoreError::AdminConflict)).unwrap();
    tokio::task::yield_now().await;
    // The failed tick starts a two-second delay. A skipped retry must keep it.
    tokio::time::advance(Duration::from_secs(2)).await;
    tokio::task::yield_now().await;
    assert!(receiver.is_empty());
    drop(permit);
    tokio::time::advance(Duration::from_secs(1)).await;
    tokio::task::yield_now().await;
    assert!(receiver.is_empty());
    drop(sender);
    tokio::time::advance(Duration::from_secs(1)).await;
    tokio::task::yield_now().await;
    let MessageStoreCommand::RetentionTick { response } = receiver.try_recv().unwrap().command
    else {
        panic!("expected retry")
    };
    tokio::time::advance(Duration::from_secs(60)).await;
    assert!(receiver.is_empty());
    stop.cancel();
    task.await.unwrap();
    assert!(response.is_closed());
    assert!(receiver.recv().await.is_none());
}
