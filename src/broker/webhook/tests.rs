use std::sync::Arc;

use axum::{
    Router,
    body::Bytes,
    http::{HeaderMap, Method, StatusCode, header::LOCATION},
    response::IntoResponse,
    routing::post,
};
use rusqlite::Connection;
use tokio::{
    sync::{Semaphore, mpsc},
    time::timeout,
};

use crate::{
    broker::{
        message::{MessageHeaders, MessageId, MessageMetadata, NewMessage, PublishTarget},
        metrics::BrokerMetrics,
        publish::PublishOutcome,
        resource::{EntityKey, SubscriptionDefinition, SubscriptionKey},
        retry::DeadLetterReason,
        security::{OAuth2Identity, Principal, authorization::AuthorizationPolicy},
        store::actor::{MessageStoreHandle, MessageStoreWorker, start_message_store},
    },
    test_support::TestServer,
};

use super::*;

const TEST_TIMEOUT: Duration = Duration::from_secs(10);

struct Fixture {
    directory: tempfile::TempDir,
    store: MessageStoreHandle,
    worker: MessageStoreWorker,
    namespace: EntityName,
    target: DeliveryTarget,
    publish_target: PublishTarget,
}

impl Fixture {
    async fn start() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let (store, worker) = timeout(
            TEST_TIMEOUT,
            start_message_store(directory.path().join("spool.db")),
        )
        .await
        .unwrap()
        .unwrap();
        let namespace: EntityName = "veyra".parse().unwrap();
        let queue: EntityName = "integrations".parse().unwrap();
        let publish_target = PublishTarget::Queue(queue.clone());
        store.create_namespace(namespace.clone()).await.unwrap();
        store
            .create_entity(EntityKey::new(namespace.clone(), publish_target.clone()))
            .await
            .unwrap();
        Self {
            directory,
            store,
            worker,
            namespace,
            target: DeliveryTarget::Queue(queue),
            publish_target,
        }
    }

    fn binding(&self, endpoint: &reqwest::Url) -> WebhookBinding {
        WebhookBinding::try_new(
            self.namespace.clone(),
            self.target.clone(),
            endpoint.as_str(),
        )
        .unwrap()
    }

    fn adapter(&self, endpoint: &reqwest::Url, settings: WebhookSettings) -> WebhookAdapter {
        WebhookAdapter::new(self.store.clone(), self.binding(endpoint), settings).unwrap()
    }

    fn connection(&self) -> Connection {
        let connection = Connection::open(self.directory.path().join("spool.db")).unwrap();
        connection.busy_timeout(TEST_TIMEOUT).unwrap();
        connection
    }

    fn state(&self, message_id: MessageId) -> DeliveryState {
        self.connection()
            .query_row(
                "SELECT id, state, attempt_count, available_at_unix_ms, lease_token IS NOT NULL
                 FROM deliveries WHERE message_id = ?1",
                [i64::try_from(message_id.as_u64()).unwrap()],
                |row| {
                    Ok(DeliveryState {
                        id: row.get(0)?,
                        state: row.get(1)?,
                        attempt: row.get(2)?,
                        available_at: row.get(3)?,
                        has_lease: row.get(4)?,
                    })
                },
            )
            .unwrap()
    }

    fn assert_delivery(
        &self,
        message_id: MessageId,
        expected_state: &str,
        attempt: i64,
    ) -> DeliveryState {
        let state = self.state(message_id);
        assert_eq!(state.state, expected_state);
        assert_eq!(state.attempt, attempt);
        assert_eq!(state.has_lease, expected_state == "leased");
        state
    }

    fn make_retry_due(&self, id: i64) {
        assert_eq!(
            self.connection().execute(
                "UPDATE deliveries SET available_at_unix_ms = 0 WHERE id = ?1 AND state = 'available'",
                [id],
            ).unwrap(),
            1
        );
    }

    async fn reserve(&self) -> LeasedDelivery {
        self.store
            .receive(self.namespace.clone(), self.target.clone())
            .await
            .unwrap()
            .unwrap()
    }

    async fn publish(&self, subject: &str, payload: &'static [u8], key: Option<&str>) -> MessageId {
        let headers =
            MessageHeaders::try_from_entries(vec![("application-metadata".into(), "Grüße".into())])
                .unwrap();
        let metadata = MessageMetadata::try_new(
            headers,
            Some("test-correlation".into()),
            key.map(str::to_owned),
        )
        .unwrap();
        let message = NewMessage::try_new(
            self.publish_target.clone(),
            subject.parse().unwrap(),
            "application/octet-stream".parse().unwrap(),
            Bytes::from_static(payload),
            metadata,
        )
        .unwrap();
        let PublishOutcome::Created(receipt) = self
            .store
            .publish(self.namespace.clone(), message)
            .await
            .unwrap()
        else {
            panic!("expected a newly published message");
        };
        receipt.message_id()
    }

    async fn shutdown(self) {
        drop(self.store);
        timeout(TEST_TIMEOUT, self.worker.join())
            .await
            .unwrap()
            .unwrap();
    }
}

#[derive(Debug, PartialEq, Eq)]
struct DeliveryState {
    id: i64,
    state: String,
    attempt: i64,
    available_at: i64,
    has_lease: bool,
}

async fn next_request<T>(requests: &mut mpsc::UnboundedReceiver<T>) -> T {
    timeout(TEST_TIMEOUT, requests.recv())
        .await
        .unwrap()
        .unwrap()
}

#[test]
fn webhook_validates_binding_settings_and_attempt_budget() {
    let namespace: EntityName = "veyra".parse().unwrap();
    let target = DeliveryTarget::Queue("integrations".parse().unwrap());
    for endpoint in [
        "http://127.0.0.1:4000/webhook",
        "https://example.com/webhook",
    ] {
        let binding = WebhookBinding::try_new(namespace.clone(), target.clone(), endpoint).unwrap();
        assert_eq!(binding.namespace(), &namespace);
        assert_eq!(binding.target(), &target);
        assert_eq!(binding.endpoint().as_str(), endpoint);
    }
    for endpoint in [
        "ftp://example.com/webhook",
        "https://user:password@example.com/webhook",
        "https://example.com/webhook#fragment",
        "https://example.com/webhook#",
    ] {
        assert!(matches!(
            WebhookBinding::try_new(namespace.clone(), target.clone(), endpoint),
            Err(WebhookConfigError::InvalidEndpoint(_))
        ));
    }
    let five_seconds = Duration::from_secs(5);
    for batch in [0, 5] {
        assert!(matches!(
            WebhookSettings::try_new(batch, five_seconds),
            Err(WebhookConfigError::BatchSizeOutOfRange)
        ));
    }
    for batch in [1, 4] {
        assert_eq!(
            WebhookSettings::try_new(batch, five_seconds)
                .unwrap()
                .batch_size(),
            batch
        );
    }
    for duration in [Duration::ZERO, Duration::from_millis(5_001)] {
        assert!(matches!(
            WebhookSettings::try_new(4, duration),
            Err(WebhookConfigError::AttemptDurationOutOfRange)
        ));
    }
    let settings = WebhookSettings::default();
    assert_eq!(settings.batch_size(), 4);
    assert_eq!(settings.max_attempt_duration(), five_seconds);

    let now = SystemTime::UNIX_EPOCH + Duration::from_secs(50);
    for (remaining, budget) in [
        (30_000, Some(5_000)),
        (5_000, Some(4_750)),
        (1_000, Some(750)),
        (251, Some(1)),
        (250, None),
        (249, None),
        (0, None),
    ] {
        assert_eq!(
            attempt_budget(now + Duration::from_millis(remaining), now, five_seconds),
            budget.map(Duration::from_millis),
        );
    }
    assert_eq!(
        attempt_budget(SystemTime::UNIX_EPOCH, now, five_seconds),
        None
    );
}

#[tokio::test]
async fn webhook_delivers_original_payload_and_completes_delivery() {
    let fixture = Fixture::start().await;
    let (sent, mut received) = mpsc::unbounded_channel();
    let server = TestServer::start(Router::new().route(
        "/deliver",
        post(move |method: Method, headers: HeaderMap, body: Bytes| {
            let sent = sent.clone();
            async move {
                sent.send((method, headers, body)).unwrap();
                StatusCode::NO_CONTENT
            }
        }),
    ))
    .await;

    let payload = b"\x00\xff\x80\x10";
    let message_id = fixture
        .publish("delivery.ok", payload, Some("producer-dedupe"))
        .await;
    let adapter = fixture.adapter(&server.endpoint, WebhookSettings::default());
    let delivery_id = fixture.state(message_id).id;
    fixture
        .store
        .set_delivery_state(
            fixture.namespace.clone(),
            fixture.target.clone(),
            true,
            "test".into(),
        )
        .await
        .unwrap();
    assert_eq!(adapter.process_once().await.unwrap(), 0);
    assert!(received.try_recv().is_err());
    fixture.assert_delivery(message_id, "available", 0);
    fixture
        .store
        .set_delivery_state(
            fixture.namespace.clone(),
            fixture.target.clone(),
            false,
            "test".into(),
        )
        .await
        .unwrap();
    assert_eq!(adapter.process_once().await.unwrap(), 1);

    let (method, headers, body) = next_request(&mut received).await;
    assert_eq!(method, Method::POST);
    assert_eq!(body.as_ref(), payload);
    assert_eq!(headers["content-type"], "application/octet-stream");
    assert_eq!(headers["spool-namespace"], "veyra");
    assert_eq!(headers["spool-message-id"], message_id.as_u64().to_string());
    assert_eq!(headers["spool-delivery-id"], delivery_id.to_string());
    assert_eq!(headers["spool-subject"], "delivery.ok");
    assert_eq!(headers["spool-attempt"], "1");
    assert_eq!(
        headers["idempotency-key"],
        format!("spool:veyra:{delivery_id}")
    );
    for internal in [
        "lease-token",
        "spool-lease-token",
        "authorization",
        "application-metadata",
        "deduplication-key",
        "correlation-id",
    ] {
        assert!(
            !headers.contains_key(internal),
            "unexpected header {internal}"
        );
    }
    let state = fixture.assert_delivery(message_id, "completed", 1);
    assert_eq!(state.id, delivery_id);
    let transport: String = fixture
        .connection()
        .query_row(
            "SELECT transport FROM delivery_attempts WHERE delivery_id=?1 AND attempt=1",
            [delivery_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(transport, "webhook");
    assert!(
        fixture
            .store
            .receive(fixture.namespace.clone(), fixture.target.clone())
            .await
            .unwrap()
            .is_none()
    );

    drop(adapter);
    fixture.shutdown().await;
    server.shutdown().await;
}

fn unix_ms(time: SystemTime) -> i64 {
    i64::try_from(
        time.duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap()
}

#[tokio::test]
async fn scoped_webhook_owns_only_its_bound_target_and_settles_its_leases() {
    let fixture = Fixture::start().await;
    let server = TestServer::start(
        Router::new().route("/deliver", post(|| async { StatusCode::NO_CONTENT })),
    )
    .await;
    let adapter = WebhookAdapter::new_scoped(
        fixture.store.clone(),
        fixture.binding(&server.endpoint),
        WebhookSettings::default(),
    )
    .unwrap();
    assert!(
        adapter
            .access
            .authorize(
                &fixture.namespace,
                &DeliveryTarget::Queue("other".parse().unwrap())
            )
            .is_err()
    );
    let message_id = fixture.publish("delivery.ok", b"payload", None).await;
    let delivery = fixture
        .store
        .receive_wait(
            adapter.access.clone(),
            fixture.namespace.clone(),
            fixture.target.clone(),
            1,
            Duration::ZERO,
        )
        .await
        .unwrap()
        .pop()
        .unwrap();

    let policy = AuthorizationPolicy::parse(
        br#"
[[applications]]
namespace = "veyra"
application = "worker"
consume = ["queue:integrations"]
"#,
    )
    .unwrap();
    let external = Principal::OAuth2(OAuth2Identity {
        issuer: "https://issuer.example.test".into(),
        subject: "worker".into(),
        client_id: "worker".into(),
        namespace: fixture.namespace.clone(),
        application: "worker".parse().unwrap(),
    });
    let access = policy
        .consumer_access(&external, &fixture.namespace)
        .unwrap();
    let settlement = LeaseSettlement::new(
        fixture.namespace.clone(),
        delivery.id(),
        delivery.lease().token(),
    );
    assert!(matches!(
        fixture.store.complete(access, settlement).await,
        Err(StoreError::LeaseLost)
    ));
    adapter.process_delivery(delivery).await.unwrap();
    fixture.assert_delivery(message_id, "completed", 1);
    drop(adapter);
    fixture.shutdown().await;
    server.shutdown().await;
}

#[tokio::test]
async fn webhook_retries_failed_requests_with_stable_delivery_identity() {
    use opentelemetry::metrics::MeterProvider;
    use opentelemetry_sdk::metrics::{
        InMemoryMetricExporter, SdkMeterProvider,
        data::{AggregatedMetrics, MetricData},
    };
    use std::sync::atomic::{AtomicUsize, Ordering};

    let exporter = InMemoryMetricExporter::default();
    let provider = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();

    let fixture = Fixture::start().await;
    let (sent, mut received) = mpsc::unbounded_channel();
    let attempts = Arc::new(AtomicUsize::new(0));
    let server = TestServer::start(Router::new().route(
        "/deliver",
        post(move |headers: HeaderMap| {
            let sent = sent.clone();
            let attempts = attempts.clone();
            async move {
                sent.send(headers).unwrap();
                if attempts.fetch_add(1, Ordering::Relaxed) == 0 {
                    StatusCode::SERVICE_UNAVAILABLE
                } else {
                    StatusCode::NO_CONTENT
                }
            }
        }),
    ))
    .await;
    let mut adapter = fixture.adapter(&server.endpoint, WebhookSettings::default());
    adapter.metrics = BrokerMetrics::new(&provider.meter("spool.broker"));
    let message_id = fixture.publish("delivery.busy", b"retry", None).await;

    let before = unix_ms(SystemTime::now());
    assert_eq!(adapter.process_once().await.unwrap(), 1);
    let after = unix_ms(SystemTime::now());
    let first = next_request(&mut received).await;
    assert!(received.try_recv().is_err());
    let retry = fixture.assert_delivery(message_id, "available", 1);
    assert!((before + 1_000..=after + 1_000).contains(&retry.available_at));
    fixture.make_retry_due(retry.id);

    assert_eq!(adapter.process_once().await.unwrap(), 1);
    let second = next_request(&mut received).await;
    assert!(received.try_recv().is_err());
    assert_eq!(first["spool-attempt"], "1");
    assert_eq!(second["spool-attempt"], "2");
    for header in ["spool-message-id", "spool-delivery-id", "idempotency-key"] {
        assert_eq!(first[header], second[header]);
    }
    assert_eq!(first["spool-message-id"], message_id.as_u64().to_string());
    assert_eq!(first["spool-delivery-id"], retry.id.to_string());
    assert_eq!(
        first["idempotency-key"],
        format!("spool:veyra:{}", retry.id)
    );
    assert_eq!(
        fixture.assert_delivery(message_id, "completed", 2).id,
        retry.id
    );

    provider.force_flush().unwrap();
    let exported = exporter.get_finished_metrics().unwrap();
    let metric = exported
        .iter()
        .flat_map(|r| r.scope_metrics())
        .flat_map(|s| s.metrics())
        .find(|m| m.name() == "spool.broker.webhook.failures")
        .unwrap();
    let AggregatedMetrics::U64(MetricData::Sum(sum)) = metric.data() else {
        panic!("expected webhook failure counter");
    };
    let point = sum.data_points().next().unwrap();
    assert_eq!(sum.data_points().count(), 1);
    assert_eq!(point.value(), 1);
    assert!(
        point
            .attributes()
            .any(|a| a.key.as_str() == "reason" && a.value.as_str() == "http_5xx")
    );
    provider.shutdown().unwrap();

    drop(adapter);
    fixture.shutdown().await;
    server.shutdown().await;
}

#[tokio::test]
async fn webhook_leaves_terminal_failure_to_broker_policy() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let mut fixture = Fixture::start().await;
    let redirects = Arc::new(AtomicUsize::new(0));
    let redirected = redirects.clone();
    let (sent, mut received) = mpsc::unbounded_channel();
    let server = TestServer::start(
        Router::new()
            .route(
                "/deliver",
                post(move |headers: HeaderMap| {
                    let sent = sent.clone();
                    async move {
                        let reject = headers["spool-subject"] == "delivery.reject";
                        sent.send(headers).unwrap();
                        if reject {
                            StatusCode::BAD_REQUEST.into_response()
                        } else {
                            (StatusCode::TEMPORARY_REDIRECT, [(LOCATION, "/redirected")])
                                .into_response()
                        }
                    }
                }),
            )
            .route(
                "/redirected",
                post(move || {
                    let redirected = redirected.clone();
                    async move {
                        redirected.fetch_add(1, Ordering::Relaxed);
                        StatusCode::NO_CONTENT
                    }
                }),
            ),
    )
    .await;
    let adapter = fixture.adapter(&server.endpoint, WebhookSettings::default());
    let rejected = fixture.publish("delivery.reject", b"reject me", None).await;
    let id = fixture.state(rejected).id;
    assert_eq!(
        fixture
            .connection()
            .execute(
                "UPDATE deliveries SET attempt_count = 4 WHERE id = ?1",
                [id]
            )
            .unwrap(),
        1
    );
    assert_eq!(adapter.process_once().await.unwrap(), 1);
    assert_eq!(next_request(&mut received).await["spool-attempt"], "5");
    assert!(received.try_recv().is_err());
    fixture.assert_delivery(rejected, "dead_lettered", 5);
    let letters = fixture
        .store
        .list_dead_letters(fixture.namespace.clone(), fixture.target.clone(), 10)
        .await
        .unwrap();
    assert_eq!(letters.len(), 1);
    assert_eq!(letters[0].id().as_u64(), u64::try_from(id).unwrap());
    assert_eq!(letters[0].message().id(), rejected);
    assert_eq!(
        letters[0].message().message().payload().as_ref(),
        b"reject me"
    );
    assert_eq!(letters[0].reason(), DeadLetterReason::MaxAttemptsExceeded);
    drop(adapter);

    let topic: EntityName = "work".parse().unwrap();
    let subscription: EntityName = "redirects".parse().unwrap();
    fixture.publish_target = PublishTarget::Topic(topic.clone());
    fixture
        .store
        .create_entity(EntityKey::new(
            fixture.namespace.clone(),
            fixture.publish_target.clone(),
        ))
        .await
        .unwrap();
    let key = SubscriptionKey::new(
        fixture.namespace.clone(),
        topic.clone(),
        subscription.clone(),
    );
    fixture
        .store
        .create_subscription(
            SubscriptionDefinition::try_new(key, vec!["delivery.*".into()]).unwrap(),
        )
        .await
        .unwrap();
    fixture.target = DeliveryTarget::Subscription {
        topic,
        subscription,
    };
    let adapter = fixture.adapter(&server.endpoint, WebhookSettings::default());
    let redirected_id = fixture
        .publish("delivery.redirect", b"redirect", None)
        .await;
    assert_eq!(adapter.process_once().await.unwrap(), 1);
    assert_eq!(
        next_request(&mut received).await["spool-subject"],
        "delivery.redirect"
    );
    assert!(received.try_recv().is_err());
    assert_eq!(redirects.load(Ordering::Relaxed), 0);
    fixture.assert_delivery(redirected_id, "available", 1);

    drop(adapter);
    fixture.shutdown().await;
    server.shutdown().await;
}

async fn gated_receiver() -> (
    TestServer,
    Arc<Semaphore>,
    mpsc::UnboundedReceiver<HeaderMap>,
) {
    let gate = Arc::new(Semaphore::new(0));
    let response_gate = gate.clone();
    let (sent, received) = mpsc::unbounded_channel();
    let server = TestServer::start(Router::new().route(
        "/deliver",
        post(move |headers: HeaderMap| {
            let sent = sent.clone();
            let response_gate = response_gate.clone();
            async move {
                sent.send(headers).unwrap();
                response_gate.acquire().await.unwrap().forget();
                StatusCode::NO_CONTENT
            }
        }),
    ))
    .await;
    (server, gate, received)
}

#[tokio::test]
async fn webhook_respects_attempt_timeout_and_handles_lost_leases() {
    use crate::broker::{delivery::Lease, message::StoredMessage};
    use rusqlite::params;

    let fixture = Fixture::start().await;
    let (server, gate, mut received) = gated_receiver().await;
    let settings = WebhookSettings::try_new(1, Duration::from_millis(300)).unwrap();
    let adapter = fixture.adapter(&server.endpoint, settings);
    let slow = fixture.publish("delivery.slow", b"blocked", None).await;
    timeout(TEST_TIMEOUT, async {
        let (batch, headers) = tokio::join!(adapter.process_once(), next_request(&mut received));
        assert_eq!(headers["spool-message-id"], slow.as_u64().to_string());
        assert_eq!(batch.unwrap(), 1);
    })
    .await
    .unwrap();
    fixture.assert_delivery(slow, "available", 1);
    assert!(received.try_recv().is_err());
    gate.add_permits(1);
    drop(adapter);
    fixture.shutdown().await;
    timeout(TEST_TIMEOUT, server.shutdown()).await.unwrap();

    let fixture = Fixture::start().await;
    let (server, _gate, mut received) = gated_receiver().await;
    let adapter = fixture.adapter(&server.endpoint, WebhookSettings::default());
    let short = fixture.publish("delivery.ok", b"short lease", None).await;
    let delivery = fixture.reserve().await;
    let expires_at = unix_ms(SystemTime::now() + Duration::from_millis(100));
    let id = fixture.state(short).id;
    assert_eq!(
        fixture
            .connection()
            .execute(
                "UPDATE deliveries SET lease_expires_at_unix_ms = ?1 WHERE id = ?2",
                params![expires_at, id],
            )
            .unwrap(),
        1
    );
    let snapshot = fixture.assert_delivery(short, "leased", 1);
    let short_lease = Lease::new(
        delivery.lease().token(),
        SystemTime::UNIX_EPOCH + Duration::from_millis(u64::try_from(expires_at).unwrap()),
    );
    let stored = delivery.message();
    let same_delivery = LeasedDelivery::new(
        delivery.id(),
        delivery.namespace().clone(),
        delivery.target().clone(),
        StoredMessage::new(stored.id(), stored.accepted_at(), stored.message().clone()),
        short_lease,
        delivery.attempt_count(),
    );
    adapter.process_delivery(same_delivery).await.unwrap();
    assert!(received.try_recv().is_err());
    assert_eq!(fixture.state(short), snapshot);
    drop(adapter);
    fixture.shutdown().await;
    timeout(TEST_TIMEOUT, server.shutdown()).await.unwrap();

    let fixture = Fixture::start().await;
    let (server, gate, mut received) = gated_receiver().await;
    let adapter = fixture.adapter(&server.endpoint, WebhookSettings::default());
    let lost = fixture.publish("delivery.ok", b"lost lease", None).await;
    let delivery = fixture.reserve().await;
    let (id, token) = (delivery.id(), delivery.lease().token());
    let second_consumer = fixture.store.clone();
    let abandoned = timeout(TEST_TIMEOUT, async {
        let (result, abandoned) = tokio::join!(adapter.process_delivery(delivery), async {
            let headers = next_request(&mut received).await;
            assert_eq!(headers["spool-delivery-id"], id.as_u64().to_string());
            second_consumer
                .abandon(
                    ConsumerAccess::Trusted,
                    LeaseSettlement::new(fixture.namespace.clone(), id, token),
                )
                .await
                .unwrap();
            let abandoned = fixture.assert_delivery(lost, "available", 1);
            gate.add_permits(1);
            abandoned
        });
        result.unwrap();
        abandoned
    })
    .await
    .unwrap();
    assert_eq!(fixture.state(lost), abandoned);
    assert!(received.try_recv().is_err());
    drop(second_consumer);
    drop(adapter);
    fixture.shutdown().await;
    timeout(TEST_TIMEOUT, server.shutdown()).await.unwrap();
}

#[tokio::test]
async fn webhook_processes_bounded_batches_and_drains_on_shutdown() {
    let fixture = Fixture::start().await;
    let (server, gate, mut received) = gated_receiver().await;
    let mut messages = Vec::new();
    for _ in 0..6 {
        messages.push(fixture.publish("delivery.ok", b"batch", None).await);
    }

    let shutdown = CancellationToken::new();
    let adapter = fixture.adapter(&server.endpoint, WebhookSettings::default());
    let worker = tokio::spawn(adapter.run(shutdown.clone()));
    timeout(TEST_TIMEOUT, async {
        let mut leased = std::collections::HashSet::new();
        for _ in 0..4 {
            let headers = next_request(&mut received).await;
            assert!(
                leased.insert(
                    headers["spool-message-id"]
                        .to_str()
                        .unwrap()
                        .parse::<u64>()
                        .unwrap()
                )
            );
        }
        for &message_id in &messages[..4] {
            assert!(leased.contains(&message_id.as_u64()));
            fixture.assert_delivery(message_id, "leased", 1);
        }
        for &message_id in &messages[4..] {
            fixture.assert_delivery(message_id, "available", 0);
        }
        assert!(received.try_recv().is_err());
        shutdown.cancel();
        gate.add_permits(4);
        worker.await.unwrap().unwrap();
    })
    .await
    .unwrap();

    for &message_id in &messages[..4] {
        fixture.assert_delivery(message_id, "completed", 1);
    }
    for &message_id in &messages[4..] {
        fixture.assert_delivery(message_id, "available", 0);
    }
    assert!(received.try_recv().is_err());
    fixture.shutdown().await;
    timeout(TEST_TIMEOUT, server.shutdown()).await.unwrap();
}

#[tokio::test]
async fn webhook_drains_batch_before_returning_storage_error() {
    let fixture = Fixture::start().await;
    let fails = fixture
        .publish("delivery.bad", b"fail settlement", None)
        .await;
    let passes = fixture.publish("delivery.ok", b"settle", None).await;
    let failed_id = fixture.state(fails).id;
    fixture
        .connection()
        .execute_batch(&format!(
            "CREATE TRIGGER fail_webhook_complete
         BEFORE UPDATE OF state ON deliveries
         WHEN NEW.state = 'completed' AND NEW.id = {failed_id}
         BEGIN
             SELECT RAISE(ABORT, 'simulated complete failure');
         END;"
        ))
        .unwrap();

    let gate = Arc::new(Semaphore::new(0));
    let slow_response = gate.clone();
    let (sent, mut received) = mpsc::unbounded_channel();
    let server = TestServer::start(Router::new().route(
        "/deliver",
        post(move |headers: HeaderMap| {
            let sent = sent.clone();
            let slow_response = slow_response.clone();
            async move {
                let blocked = headers["spool-subject"] == "delivery.ok";
                sent.send(headers).unwrap();
                if blocked {
                    slow_response.acquire().await.unwrap().forget();
                }
                StatusCode::NO_CONTENT
            }
        }),
    ))
    .await;

    let (reported, mut settlement_failed) = mpsc::unbounded_channel();
    let mut adapter = fixture.adapter(&server.endpoint, WebhookSettings::default());
    adapter.settlement_errors = Some(reported);
    let worker = tokio::spawn(adapter.run(CancellationToken::new()));
    timeout(TEST_TIMEOUT, async {
        let first = next_request(&mut received).await;
        let second = next_request(&mut received).await;
        assert_ne!(first["spool-message-id"], second["spool-message-id"]);
        next_request(&mut settlement_failed).await;
        // The only response released so far has produced the failed settlement.
        assert!(!worker.is_finished());
        fixture.assert_delivery(fails, "leased", 1);
        fixture.assert_delivery(passes, "leased", 1);
        gate.add_permits(1);
        let error = worker.await.unwrap().unwrap_err();
        assert!(matches!(
            error,
            StoreError::Complete(source) if source.to_string().contains("simulated complete failure")
        ));
    }).await.unwrap();

    fixture.assert_delivery(fails, "leased", 1);
    fixture.assert_delivery(passes, "completed", 1);
    assert!(received.try_recv().is_err());
    fixture.shutdown().await;
    timeout(TEST_TIMEOUT, server.shutdown()).await.unwrap();
}

#[tokio::test]
#[ignore = "requires cargo run --example delivery_receiver on 127.0.0.1:4000"]
async fn webhook_example_receiver_smoke_test() {
    let fixture = Fixture::start().await;
    let endpoint = reqwest::Url::parse("http://127.0.0.1:4000/webhook").unwrap();
    let settings = WebhookSettings::try_new(4, Duration::from_millis(500)).unwrap();
    let adapter = fixture.adapter(&endpoint, settings);
    let ok = fixture.publish("delivery.ok", b"demo accepted", None).await;
    let slow = fixture
        .publish("delivery.slow", b"demo timeout", None)
        .await;

    timeout(TEST_TIMEOUT, async {
        assert_eq!(adapter.process_once().await.unwrap(), 2);
        fixture.assert_delivery(ok, "completed", 1);
        let first = fixture.assert_delivery(slow, "available", 1);
        while fixture.state(slow).attempt < 2 {
            adapter.process_once().await.unwrap();
        }
        let second = fixture.assert_delivery(slow, "available", 2);
        assert_eq!(second.id, first.id);
        println!(
            "Delivery #{} retained its identity across two timed-out attempts",
            first.id
        );
    })
    .await
    .unwrap();

    drop(adapter);
    fixture.shutdown().await;
}

#[tokio::test]
async fn webhook_waits_until_the_first_scheduled_delivery() {
    let fixture = Fixture::start().await;
    let (sent, mut received) = mpsc::unbounded_channel();
    let server = TestServer::start(Router::new().route(
        "/deliver",
        post(move || {
            let sent = sent.clone();
            async move {
                sent.send(SystemTime::now()).unwrap();
                StatusCode::NO_CONTENT
            }
        }),
    ))
    .await;
    let schedule = unix_ms(SystemTime::now()) + 1_500;
    let input = NewMessage::try_new(
        fixture.publish_target.clone(),
        "delivery.scheduled".parse().unwrap(),
        "text/plain".parse().unwrap(),
        Bytes::from_static(b"scheduled"),
        MessageMetadata::try_new(
            MessageHeaders::try_from_entries(Vec::new()).unwrap(),
            None,
            None,
        )
        .unwrap(),
    )
    .unwrap()
    .with_schedule(schedule);
    let PublishOutcome::Created(receipt) = fixture
        .store
        .publish(fixture.namespace.clone(), input)
        .await
        .unwrap()
    else {
        panic!("expected publish")
    };
    let adapter = fixture.adapter(&server.endpoint, WebhookSettings::default());
    let shutdown = CancellationToken::new();
    let task = tokio::spawn(adapter.run(shutdown.clone()));
    let attempted_at = timeout(TEST_TIMEOUT, received.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(unix_ms(attempted_at) >= schedule);
    shutdown.cancel();
    timeout(TEST_TIMEOUT, task).await.unwrap().unwrap().unwrap();
    fixture.assert_delivery(receipt.message_id(), "completed", 1);

    fixture.shutdown().await;
    server.shutdown().await;
}
