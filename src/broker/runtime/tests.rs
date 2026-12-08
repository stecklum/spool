use std::{path::Path, sync::Arc, time::Duration};

use axum::{Router, body::Bytes, http::HeaderMap, http::StatusCode, routing::post};
use reqwest::{Client, Response, Url};
use serde_json::{Value, json};
use tokio::sync::{Semaphore, mpsc};
use tokio::time::timeout;

use crate::{
    broker::{delivery::DeliveryTarget, security::authorization::AuthorizationPolicy},
    test_support::TestServer,
};

use super::*;

const WAIT: Duration = Duration::from_secs(10);
const TOKEN: &str = "aabbccddaabbccddaabbccddaabbccddaabbccddaabbccddaabbccddaabbccdd";

#[tokio::test]
async fn runtime_waits_for_shutdown_before_returning_a_signal_error() {
    let (cleaned_up, mut complete) = tokio::sync::oneshot::channel();
    let signal = std::future::ready(Err(io::Error::other("signal stream closed")));
    let runtime = run_until_shutdown(signal, |stop| async move {
        stop.cancelled().await;
        cleaned_up.send(()).unwrap();
        Err(io::Error::other("runtime cleanup failed").into())
    });

    let error = timeout(WAIT, runtime).await.unwrap().unwrap_err();
    complete.try_recv().unwrap();
    assert_eq!(error.to_string(), "signal stream closed");
}

#[test]
fn managed_instance_waits_for_cleanup_after_reload_or_shutdown() {
    use std::{
        pin::pin,
        task::{Context, Poll, Waker},
    };
    use tokio::sync::oneshot;

    for stop_broker in [false, true] {
        let shutdown = CancellationToken::new();
        let (updates, mut active) = watch::channel(0);
        let (started, mut running) = oneshot::channel();
        let (finish_cleanup, cleanup) = oneshot::channel();
        let change = wait_change(&mut active, &shutdown, |version| *version == 2);
        let mut instance = pin!(run_managed_instance(&shutdown, change, |stop| {
            started.send(stop.clone()).unwrap();
            async move {
                stop.cancelled().await;
                cleanup.await.unwrap();
                Ok(())
            }
        }));
        let mut context = Context::from_waker(Waker::noop());

        assert!(instance.as_mut().poll(&mut context).is_pending());
        let stop = running.try_recv().unwrap();
        updates.send_replace(1);
        assert!(instance.as_mut().poll(&mut context).is_pending());
        assert!(!stop.is_cancelled());

        if stop_broker {
            shutdown.cancel();
        } else {
            updates.send_replace(2);
        }
        assert!(instance.as_mut().poll(&mut context).is_pending());
        assert!(stop.is_cancelled());

        finish_cleanup.send(()).unwrap();
        assert!(matches!(
            instance.as_mut().poll(&mut context),
            Poll::Ready(Ok(ControlFlow::Continue(())))
        ));
    }
}

#[tokio::test]
async fn managed_instance_returns_completion_and_failure() {
    use std::future::{pending, ready};

    let shutdown = CancellationToken::new();
    let completed = run_managed_instance(&shutdown, pending(), |_| ready(Ok(()))).await;
    assert!(matches!(completed, Ok(ControlFlow::Break(()))));

    let failed = run_managed_instance(&shutdown, pending(), |_| {
        ready(Err(StoreError::WorkerStopped))
    })
    .await;
    assert!(matches!(failed, Err(StoreError::WorkerStopped)));
}

struct Runtime {
    shutdown: CancellationToken,
    task: tokio::task::JoinHandle<Result<(), ComponentError>>,
    url: Url,
    client: Client,
}

impl Runtime {
    async fn start(database_path: &Path, webhook: Option<WebhookBinding>) -> Self {
        Self::start_with_authorization(database_path, webhook, None).await
    }

    async fn start_with_authorization(
        database_path: &Path,
        webhook: Option<WebhookBinding>,
        authorization: Option<AuthorizationPolicy>,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let bind_addr = listener.local_addr().unwrap();
        let config = BrokerConfig {
            monitoring: None,
            bind_addr,
            allow_remote_bind: false,
            database_path: database_path.to_owned(),
            api_token: TOKEN.parse().unwrap(),
            webhook,
            oauth2: None,
            authorization,
        };
        Self::spawn(listener, config)
    }

    fn spawn(listener: TcpListener, config: BrokerConfig) -> Self {
        let port = listener.local_addr().unwrap().port();
        let url = Url::parse(&format!("http://127.0.0.1:{port}/")).unwrap();
        let shutdown = CancellationToken::new();
        let task = tokio::spawn(run_broker_on(listener, config, shutdown.clone()));
        let client = Client::builder().no_proxy().timeout(WAIT).build().unwrap();
        Self {
            shutdown,
            task,
            url,
            client,
        }
    }

    async fn post(&self, route: &str, body: Value) -> Response {
        self.post_as(TOKEN, route, body).await
    }

    async fn post_as(&self, credential: &str, route: &str, body: Value) -> Response {
        self.client
            .post(
                self.url
                    .join(&format!("v1/namespaces/demo/{route}"))
                    .unwrap(),
            )
            .bearer_auth(credential)
            .json(&body)
            .send()
            .await
            .unwrap()
    }

    async fn create_namespace(&self, name: &str) {
        let response = self
            .client
            .post(self.url.join("v1/namespaces").unwrap())
            .bearer_auth(TOKEN)
            .json(&json!({"name": name}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CREATED);
    }

    async fn publish(&self, queue: &str) -> Value {
        let response = self
            .post(
                "publish",
                json!({
                    "target":{"kind":"queue","name":queue}, "subject":"delivery.ok",
                    "contentType":"application/octet-stream", "payloadBase64":"AAH/gA==",
                }),
            )
            .await;
        assert_eq!(response.status(), StatusCode::CREATED);
        response.json().await.unwrap()
    }
}

#[tokio::test]
async fn broker_runtime_checks_the_actual_listener_address() {
    let directory = tempfile::tempdir().unwrap();
    let database_path = directory.path().join("spool.db");
    let config = |allow_remote_bind| BrokerConfig {
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        allow_remote_bind,
        database_path: database_path.clone(),
        api_token: TOKEN.parse().unwrap(),
        webhook: None,
        oauth2: None,
        authorization: None,
        monitoring: None,
    };

    let listener = TcpListener::bind("0.0.0.0:0").await.unwrap();
    let error = run_broker_on(listener, config(false), CancellationToken::new())
        .await
        .unwrap_err();
    assert!(error.to_string().contains("SPOOL_ALLOW_REMOTE_BIND=1"));
    assert!(!database_path.exists());

    let listener = TcpListener::bind("0.0.0.0:0").await.unwrap();
    let runtime = Runtime::spawn(listener, config(true));
    let response = runtime
        .client
        .get(runtime.url.join("livez").unwrap())
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    runtime.shutdown.cancel();
    timeout(WAIT, runtime.task).await.unwrap().unwrap().unwrap();
    assert_database_released(&database_path);
}

fn webhook(endpoint: &Url, queue: &str) -> WebhookBinding {
    WebhookBinding::try_new(
        "demo".parse().unwrap(),
        DeliveryTarget::Queue(queue.parse().unwrap()),
        endpoint.as_str(),
    )
    .unwrap()
}

fn persisted(database_path: &Path, id: &Value) -> (String, Vec<u8>) {
    let db = rusqlite::Connection::open(database_path).unwrap();
    db.query_row(
        "SELECT d.state, m.payload FROM deliveries AS d JOIN messages AS m ON m.id = d.message_id WHERE m.id = ?1",
        [id.as_str().unwrap().parse::<i64>().unwrap()],
        |row| Ok((row.get(0)?, row.get(1)?)),
    ).unwrap()
}

fn assert_database_released(database_path: &Path) {
    let db = rusqlite::Connection::open(database_path).unwrap();
    let mode: String = db
        .pragma_update_and_check(None, "journal_mode", "DELETE", |row| row.get(0))
        .unwrap();
    assert_eq!(mode, "delete");
}

#[tokio::test]
async fn broker_runtime_starts_serves_and_shuts_down_cleanly() {
    let directory = tempfile::tempdir().unwrap();
    let db = directory.path().join("spool.db");
    let runtime = Runtime::start(&db, None).await;
    assert_eq!(
        runtime
            .client
            .get(runtime.url.join("livez").unwrap())
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    runtime.create_namespace("demo").await;
    for queue in ["jobs", "webhook-jobs"] {
        assert_eq!(
            runtime.post("queues", json!({"name":queue})).await.status(),
            StatusCode::CREATED
        );
    }

    let published = runtime.publish("jobs").await;
    let received = runtime
        .post("receive", json!({"target":{"kind":"queue","name":"jobs"}}))
        .await;
    assert_eq!(received.status(), StatusCode::OK);
    let batch: Value = received.json().await.unwrap();
    let delivery = &batch["deliveries"][0];
    assert_eq!(delivery["message"]["messageId"], published["messageId"]);
    assert_eq!(
        runtime
            .post(
                &format!(
                    "deliveries/{}/complete",
                    delivery["deliveryId"].as_str().unwrap()
                ),
                json!({"leaseToken":delivery["lease"]["token"]}),
            )
            .await
            .status(),
        StatusCode::NO_CONTENT
    );
    runtime.shutdown.cancel();
    timeout(WAIT, runtime.task).await.unwrap().unwrap().unwrap();
    assert_eq!(
        persisted(&db, &published["messageId"]),
        ("completed".into(), vec![0, 1, 255, 128])
    );
    assert_database_released(&db);

    let gate = Arc::new(Semaphore::new(0));
    let handler_gate = gate.clone();
    let (sent, mut entered) = mpsc::unbounded_channel();
    let receiver = TestServer::start(Router::new().route(
        "/deliver",
        post(move |headers: HeaderMap, body: Bytes| {
            let sent = sent.clone();
            let handler_gate = handler_gate.clone();
            async move {
                sent.send((headers, body)).unwrap();
                handler_gate.acquire().await.unwrap().forget();
                StatusCode::NO_CONTENT
            }
        }),
    ))
    .await;

    let missing = Runtime::start(&db, Some(webhook(&receiver.endpoint, "missing"))).await;
    let error = timeout(WAIT, missing.task)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        "configured webhook target does not exist"
    );
    assert_database_released(&db);

    let runtime = Runtime::start(&db, Some(webhook(&receiver.endpoint, "webhook-jobs"))).await;
    let published = runtime.publish("webhook-jobs").await;
    let (headers, payload) = timeout(WAIT, entered.recv()).await.unwrap().unwrap();
    assert_eq!(
        headers["spool-message-id"],
        published["messageId"].as_str().unwrap()
    );
    assert_eq!(payload.as_ref(), [0, 1, 255, 128]);
    assert_eq!(persisted(&db, &published["messageId"]).0, "leased");
    runtime.shutdown.cancel();
    assert!(!runtime.task.is_finished());
    gate.add_permits(1);
    timeout(WAIT, runtime.task).await.unwrap().unwrap().unwrap();
    assert_eq!(persisted(&db, &published["messageId"]).0, "completed");
    assert_database_released(&db);

    let connection = rusqlite::Connection::open(&db).unwrap();
    connection
        .execute_batch(
            "CREATE TRIGGER fail_webhook_settlement BEFORE UPDATE OF state ON deliveries
         WHEN NEW.state = 'completed' AND NEW.target_name = 'webhook-jobs'
         BEGIN SELECT RAISE(ABORT, 'simulated component failure'); END;",
        )
        .unwrap();
    drop(connection);
    let runtime = Runtime::start(&db, Some(webhook(&receiver.endpoint, "webhook-jobs"))).await;
    let published = runtime.publish("webhook-jobs").await;
    let _ = timeout(WAIT, entered.recv()).await.unwrap().unwrap();
    gate.add_permits(1);
    let error = timeout(WAIT, runtime.task)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert!(matches!(
        error.downcast_ref::<StoreError>(),
        Some(StoreError::Complete(_))
    ));
    assert!(runtime.shutdown.is_cancelled());
    assert!(
        tokio::net::TcpStream::connect((
            runtime.url.host_str().unwrap(),
            runtime.url.port().unwrap()
        ))
        .await
        .is_err()
    );
    assert_eq!(persisted(&db, &published["messageId"]).0, "leased");
    assert_database_released(&db);
    timeout(WAIT, receiver.shutdown()).await.unwrap();
}

#[tokio::test]
async fn broker_runtime_checks_webhook_subscription_without_loading_filters() {
    let directory = tempfile::tempdir().unwrap();
    let db = directory.path().join("spool.db");
    let runtime = Runtime::start(&db, None).await;
    runtime.create_namespace("demo").await;
    assert_eq!(
        runtime
            .post("topics", json!({"name":"work"}))
            .await
            .status(),
        StatusCode::CREATED
    );
    for name in ["webhook", "other"] {
        assert_eq!(
            runtime
                .post(
                    "topics/work/subscriptions",
                    json!({"name":name,"filters":["work.*"]}),
                )
                .await
                .status(),
            StatusCode::CREATED
        );
    }
    runtime.shutdown.cancel();
    timeout(WAIT, runtime.task).await.unwrap().unwrap().unwrap();

    // A gap in the sibling subscription's filter positions makes listing the topic fail.
    let updated = rusqlite::Connection::open(&db)
        .unwrap()
        .execute(
            "UPDATE subscription_filters SET position = 1
             WHERE namespace = 'demo' AND topic_name = 'work' AND subscription_name = 'other'",
            [],
        )
        .unwrap();
    assert_eq!(updated, 1);

    let binding = |subscription: &str| {
        WebhookBinding::try_new(
            "demo".parse().unwrap(),
            DeliveryTarget::Subscription {
                topic: "work".parse().unwrap(),
                subscription: subscription.parse().unwrap(),
            },
            "http://127.0.0.1:1/deliver",
        )
        .unwrap()
    };
    let missing = Runtime::start(&db, Some(binding("missing"))).await;
    let error = timeout(WAIT, missing.task)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        "configured webhook target does not exist"
    );

    let runtime = Runtime::start(&db, Some(binding("webhook"))).await;
    assert_eq!(
        runtime
            .client
            .get(runtime.url.join("livez").unwrap())
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    runtime.shutdown.cancel();
    timeout(WAIT, runtime.task).await.unwrap().unwrap().unwrap();
}

#[tokio::test]
async fn broker_runtime_preserves_namespace_registration_across_restart() {
    let directory = tempfile::tempdir().unwrap();
    let db = directory.path().join("spool.db");
    let runtime = Runtime::start(&db, None).await;
    runtime.create_namespace("demo").await;
    assert_eq!(
        runtime
            .post("queues", json!({"name": "jobs"}))
            .await
            .status(),
        StatusCode::CREATED
    );
    let published = runtime.publish("jobs").await;
    runtime.shutdown.cancel();
    timeout(WAIT, runtime.task).await.unwrap().unwrap().unwrap();
    assert_database_released(&db);

    let runtime = Runtime::start(&db, None).await;
    for (route, expected) in [
        ("v1/namespaces/demo", json!({"name": "demo"})),
        (
            "v1/namespaces/demo/queues",
            json!({"items": [{"name": "jobs"}], "nextAfter": null}),
        ),
    ] {
        let response = runtime
            .client
            .get(runtime.url.join(route).unwrap())
            .bearer_auth(TOKEN)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.json::<Value>().await.unwrap(), expected);
    }
    let response = runtime
        .post(
            "receive",
            json!({"target": {"kind": "queue", "name": "jobs"}}),
        )
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let batch: Value = response.json().await.unwrap();
    let delivery = &batch["deliveries"][0];
    assert_eq!(delivery["message"]["messageId"], published["messageId"]);
    assert_eq!(delivery["message"]["payloadBase64"], "AAH/gA==");
    let route = format!(
        "deliveries/{}/complete",
        delivery["deliveryId"].as_str().unwrap()
    );
    assert_eq!(
        runtime
            .post(&route, json!({"leaseToken": delivery["lease"]["token"]}))
            .await
            .status(),
        StatusCode::NO_CONTENT
    );
    runtime.shutdown.cancel();
    timeout(WAIT, runtime.task).await.unwrap().unwrap().unwrap();
    assert_eq!(persisted(&db, &published["messageId"]).0, "completed");
    assert_database_released(&db);

    let webhook = WebhookBinding::try_new(
        "unknown".parse().unwrap(),
        DeliveryTarget::Queue("jobs".parse().unwrap()),
        "http://127.0.0.1:1/deliver",
    )
    .unwrap();
    let failed = Runtime::start(&db, Some(webhook)).await;
    let error = timeout(WAIT, failed.task)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        "configured webhook namespace does not exist"
    );
    assert!(
        tokio::net::TcpStream::connect((
            failed.url.host_str().unwrap(),
            failed.url.port().unwrap()
        ))
        .await
        .is_err()
    );
    assert_database_released(&db);
}

const WORKER_POLICY: &str = r#"
[[applications]]
namespace = "demo"
application = "worker"
publish = ["queue:jobs"]
consume = ["queue:jobs"]
"#;

async fn issue_worker_key(runtime: &Runtime) -> String {
    let response = runtime
        .post("api-keys", json!({"application": "worker"}))
        .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    response.json::<Value>().await.unwrap()["apiKey"]
        .as_str()
        .unwrap()
        .to_owned()
}

fn runtime_policy(path: &Path, contents: &str) -> AuthorizationPolicy {
    std::fs::write(path, contents).unwrap();
    AuthorizationPolicy::load(path).unwrap()
}

fn jobs_query() -> Value {
    json!({"target":{"kind":"queue","name":"jobs"},"waitMs":0})
}

#[tokio::test]
async fn broker_runtime_rechecks_resource_permissions_after_policy_change() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("spool.db");
    let file = dir.path().join("authorization.toml");
    let bootstrap = Runtime::start(&db, None).await;
    bootstrap.create_namespace("demo").await;
    assert_eq!(
        bootstrap
            .post("queues", json!({"name": "jobs"}))
            .await
            .status(),
        StatusCode::CREATED
    );
    let key = issue_worker_key(&bootstrap).await;
    bootstrap.shutdown.cancel();
    timeout(WAIT, bootstrap.task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    let original = runtime_policy(&file, WORKER_POLICY);
    let runtime = Runtime::start_with_authorization(&db, None, Some(original)).await;
    let message = runtime.publish("jobs").await;
    let received = runtime.post_as(&key, "receive", jobs_query()).await;
    assert_eq!(received.status(), StatusCode::OK);
    let batch = received.json::<Value>().await.unwrap();
    let lease = &batch["deliveries"][0];
    let id = lease["deliveryId"].as_str().unwrap();
    let route = format!("deliveries/{id}/complete");
    let body = json!({"leaseToken":lease["lease"]["token"]});
    runtime.shutdown.cancel();
    timeout(WAIT, runtime.task).await.unwrap().unwrap().unwrap();

    let reduced = runtime_policy(
        &file,
        &WORKER_POLICY.replace("consume = [\"queue:jobs\"]", "consume = [\"queue:other\"]"),
    );
    let runtime = Runtime::start_with_authorization(&db, None, Some(reduced)).await;
    let conn = rusqlite::Connection::open(&db).unwrap();
    let stored = || {
        conn.query_row(
        "SELECT state, lease_owner_application, lease_token, lease_expires_at_unix_ms, attempt_count FROM deliveries WHERE id = ?1",
        [id], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, Vec<u8>>(2)?, row.get::<_, i64>(3)?, row.get::<_, i64>(4)?))
    ).unwrap()
    };
    let before = stored();
    assert_eq!(before.0, "leased");
    assert_eq!(before.1, "worker");
    let response = runtime.post_as(&key, &route, body).await;
    assert_eq!(response.status(), StatusCode::CONFLICT);
    assert_eq!(
        response.json::<Value>().await.unwrap()["code"],
        "lease_lost"
    );
    assert_eq!(stored(), before);
    conn.execute(
        "UPDATE deliveries SET available_at_unix_ms = 0, lease_expires_at_unix_ms = 1 WHERE id = ?1",
        [id],
    )
    .unwrap();

    let recovered = runtime.post("receive", jobs_query()).await;
    assert_eq!(recovered.status(), StatusCode::OK);
    let recovered = recovered.json::<Value>().await.unwrap();
    let delivery = &recovered["deliveries"][0];
    assert_eq!(delivery["message"]["messageId"], message["messageId"]);
    assert_eq!(delivery["attemptCount"], 2);
    assert_ne!(delivery["lease"]["token"], lease["lease"]["token"]);
    assert_eq!(
        conn.query_row(
            "SELECT lease_owner_application FROM deliveries WHERE id = ?1",
            [id],
            |row| row.get::<_, Option<String>>(0)
        )
        .unwrap(),
        None
    );
    assert_eq!(
        runtime
            .post(&route, json!({"leaseToken": delivery["lease"]["token"]}))
            .await
            .status(),
        StatusCode::NO_CONTENT
    );
    drop(conn);
    runtime.shutdown.cancel();
    timeout(WAIT, runtime.task).await.unwrap().unwrap().unwrap();
    assert_database_released(&db);
}

#[tokio::test]
async fn broker_runtime_initializes_authorization_and_preserves_trusted_consumers() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("spool.db");
    let file = dir.path().join("authorization.toml");
    let bootstrap = Runtime::start(&db, None).await;
    bootstrap.create_namespace("demo").await;
    for queue in ["jobs", "internal"] {
        assert_eq!(
            bootstrap
                .post("queues", json!({"name": queue}))
                .await
                .status(),
            StatusCode::CREATED
        );
    }
    let key = issue_worker_key(&bootstrap).await;
    assert_eq!(
        bootstrap
            .post_as(&key, "receive", jobs_query())
            .await
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        bootstrap.post("receive", jobs_query()).await.status(),
        StatusCode::OK
    );
    bootstrap.shutdown.cancel();
    timeout(WAIT, bootstrap.task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    std::fs::write(&file, "[[applications]]\ninvalid = 1").unwrap();
    assert!(AuthorizationPolicy::load(&file).is_err());
    let unknown = runtime_policy(&file, &WORKER_POLICY.replace("demo", "missing"));
    let runtime = Runtime::start_with_authorization(&db, None, Some(unknown)).await;
    let error = timeout(WAIT, runtime.task)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert!(matches!(
        error.downcast_ref::<StoreError>(),
        Some(StoreError::NamespaceNotFound)
    ));
    assert_database_released(&db);

    let gate = Arc::new(Semaphore::new(0));
    let handler_gate = gate.clone();
    let (sent, mut entered) = mpsc::unbounded_channel();
    let receiver = TestServer::start(Router::new().route(
        "/deliver",
        post(move |body: Bytes| {
            let sent = sent.clone();
            let handler_gate = handler_gate.clone();
            async move {
                sent.send(body).unwrap();
                handler_gate.acquire().await.unwrap().forget();
                StatusCode::NO_CONTENT
            }
        }),
    ))
    .await;
    let policy = runtime_policy(&file, WORKER_POLICY);
    let runtime = Runtime::start_with_authorization(
        &db,
        Some(webhook(&receiver.endpoint, "internal")),
        Some(policy),
    )
    .await;
    assert_eq!(
        runtime
            .post_as(
                &key,
                "publish",
                json!({
                    "target":{"kind":"queue","name":"jobs"}, "subject":"delivery.ok",
                    "contentType":"text/plain", "payloadBase64":"AA=="
                })
            )
            .await
            .status(),
        StatusCode::CREATED
    );
    let response = runtime.post_as(&key, "receive", jobs_query()).await;
    assert_eq!(response.status(), StatusCode::OK);
    let response = response.json::<Value>().await.unwrap();
    let lease = &response["deliveries"][0];
    assert_eq!(
        runtime
            .post_as(
                &key,
                &format!(
                    "deliveries/{}/complete",
                    lease["deliveryId"].as_str().unwrap()
                ),
                json!({"leaseToken":lease["lease"]["token"]})
            )
            .await
            .status(),
        StatusCode::NO_CONTENT
    );

    let internal = runtime.publish("internal").await;
    assert_eq!(
        timeout(WAIT, entered.recv())
            .await
            .unwrap()
            .unwrap()
            .as_ref(),
        [0, 1, 255, 128]
    );
    assert_eq!(persisted(&db, &internal["messageId"]).0, "leased");
    runtime.shutdown.cancel();
    assert!(!runtime.task.is_finished());
    gate.add_permits(1);
    timeout(WAIT, runtime.task).await.unwrap().unwrap().unwrap();
    assert_eq!(persisted(&db, &internal["messageId"]).0, "completed");
    assert_database_released(&db);
    receiver.shutdown().await;
}
