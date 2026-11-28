use std::{path::Path, sync::Arc, time::Duration};

use axum::{Router, body::Bytes, http::HeaderMap, http::StatusCode, routing::post};
use reqwest::{Client, Response, Url};
use serde_json::{Value, json};
use tokio::sync::{Semaphore, mpsc};
use tokio::time::timeout;

use crate::{broker::delivery::DeliveryTarget, test_support::TestServer};

use super::*;

const WAIT: Duration = Duration::from_secs(10);
const TOKEN: &str = "aabbccddaabbccddaabbccddaabbccddaabbccddaabbccddaabbccddaabbccdd";

struct Runtime {
    shutdown: CancellationToken,
    task: tokio::task::JoinHandle<Result<(), ComponentError>>,
    url: Url,
    client: Client,
}

impl Runtime {
    async fn start(database_path: &Path, webhook: Option<WebhookBinding>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let bind_addr = listener.local_addr().unwrap();
        let url = Url::parse(&format!("http://{bind_addr}/")).unwrap();
        let config = BrokerConfig {
            bind_addr,
            database_path: database_path.to_owned(),
            api_token: TOKEN.parse().unwrap(),
            webhook,
            oauth2: None,
        };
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
        self.client
            .post(
                self.url
                    .join(&format!("v1/namespaces/demo/{route}"))
                    .unwrap(),
            )
            .bearer_auth(TOKEN)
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
    assert_eq!(
        runtime
            .client
            .post(runtime.url.join("events").unwrap())
            .bearer_auth(TOKEN)
            .json(&json!({"topic":"legacy.only"}))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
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
