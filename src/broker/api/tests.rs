use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde_json::{Value, json};

use crate::broker::{
    delivery::LeaseToken,
    message::{MAX_PAYLOAD_BYTES, NewMessage},
};

use super::{
    dto::{PublishRequest, ReceiveRequest},
    error::ApiError,
};

mod api_keys;
mod authorization;
pub(super) mod crash_tests;
mod oauth2;
mod operations;
mod ordering;

fn valid_publish() -> Value {
    json!({"target":{"kind":"queue","name":"jobs"}, "subject":"jobs.requested",
           "contentType":"application/octet-stream","payloadBase64":"AAH/gA=="})
}

fn publish_message(value: Value) -> Result<NewMessage, ApiError> {
    let dto: PublishRequest = serde_json::from_value(value).unwrap();
    dto.try_into()
}

#[test]
fn broker_api_validates_wire_contract_and_domain_conversions() {
    assert_eq!(
        publish_message(valid_publish()).unwrap().payload().as_ref(),
        [0, 1, 255, 128]
    );
    for size in [0, MAX_PAYLOAD_BYTES] {
        let mut value = valid_publish();
        value["payloadBase64"] = json!(STANDARD.encode(vec![0x80; size]));
        assert_eq!(publish_message(value).unwrap().payload().len(), size);
    }
    for (field, value, code) in [
        (
            "payloadBase64",
            json!("not base64"),
            "invalid_payload_encoding",
        ),
        (
            "payloadBase64",
            json!(STANDARD.encode(vec![0; MAX_PAYLOAD_BYTES + 1])),
            "payload_too_large",
        ),
        (
            "headers",
            json!([["source", "one"], ["source", "two"]]),
            "invalid_request",
        ),
        (
            "headers",
            json!([["authorization", "secret"]]),
            "invalid_request",
        ),
        ("ttlMs", json!(999), "invalid_request"),
    ] {
        let mut request = valid_publish();
        request[field] = value;
        assert_eq!(publish_message(request).err().unwrap().code(), code);
    }
    let mut request = valid_publish();
    request["namespace"] = json!("other");
    assert!(serde_json::from_value::<PublishRequest>(request).is_err());
    assert!(
        serde_json::from_value::<ReceiveRequest>(json!({
            "target":{"kind":"topic","name":"jobs"}
        }))
        .is_err()
    );

    let original = LeaseToken::generate();
    let wire = original.to_wire_string();
    let restored = LeaseToken::try_from_wire(&wire).unwrap();
    assert_eq!(original, restored);
    assert_eq!(format!("{restored:?}"), "LeaseToken([REDACTED])");
    for rejected in [
        "invalid",
        "550e8400-e29b-11d4-a716-446655440000",
        "550e8400-e29b-41d4-0716-446655440000",
        "550E8400-E29B-41D4-A716-446655440000",
        "550e8400e29b41d4a716446655440000",
    ] {
        assert!(LeaseToken::try_from_wire(rejected).is_err());
    }
}

use std::{path::Path, time::Duration};

use axum::http::StatusCode;
use reqwest::{Client, Method, Response, Url, header};
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;

use crate::{
    broker::store::actor::{MessageStoreHandle, MessageStoreWorker, start_message_store},
    config::ApiToken,
    test_support::TestServer,
};

const TEST_TOKEN: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const TEST_TIMEOUT: Duration = Duration::from_secs(10);

fn test_token() -> ApiToken {
    TEST_TOKEN.parse().unwrap()
}

const OPERATIONAL_POLICY: &str = r#"
[[applications]]
namespace = "demo"
application = "export-worker"
publish = ["queue:jobs"]
consume = ["queue:jobs"]

[[applications]]
namespace = "demo"
application = "api-client"
publish = ["queue:jobs"]
consume = ["queue:jobs"]

[[applications]]
namespace = "other"
application = "other-worker"
publish = ["queue:jobs"]
consume = ["queue:jobs"]
"#;

fn authorization_policy(contents: &str) -> super::AuthorizationPolicy {
    super::AuthorizationPolicy::parse(contents.as_bytes()).unwrap()
}

struct HttpBroker {
    server: TestServer,
    store: MessageStoreHandle,
    worker: MessageStoreWorker,
    client: Client,
    state: super::BrokerApiState,
}

impl HttpBroker {
    async fn start(path: &Path) -> Self {
        Self::start_with_oauth2(path, None).await
    }

    async fn start_with_oauth2(
        path: &Path,
        oauth2: Option<std::sync::Arc<super::OAuth2Verifier>>,
    ) -> Self {
        Self::start_with_policy(
            path,
            oauth2,
            authorization_policy(OPERATIONAL_POLICY),
            |_| {},
        )
        .await
    }

    async fn start_with_policy(
        path: &Path,
        oauth2: Option<std::sync::Arc<super::OAuth2Verifier>>,
        authorization: super::AuthorizationPolicy,
        configure: impl FnOnce(&mut super::BrokerApiState),
    ) -> Self {
        let (store, worker) = timeout(TEST_TIMEOUT, start_message_store(path.to_owned()))
            .await
            .unwrap()
            .unwrap();
        let mut state =
            super::BrokerApiState::new(store.clone(), CancellationToken::new(), authorization);
        configure(&mut state);
        let server = TestServer::start(super::router_with_state(
            state.clone(),
            test_token(),
            oauth2,
        ))
        .await;
        let client = Client::builder()
            .no_proxy()
            .timeout(TEST_TIMEOUT)
            .build()
            .unwrap();
        Self {
            server,
            store,
            worker,
            client,
            state,
        }
    }

    fn url(&self, path: &str) -> Url {
        self.server.endpoint.join(path).unwrap()
    }

    fn request(&self, method: Method, path: &str) -> reqwest::RequestBuilder {
        self.client
            .request(method, self.url(path))
            .bearer_auth(TEST_TOKEN)
    }

    async fn post(&self, path: &str, value: Value) -> Response {
        self.request(Method::POST, path)
            .json(&value)
            .send()
            .await
            .unwrap()
    }

    async fn namespace(&self, name: &str) {
        assert_eq!(
            self.post("/v1/namespaces", json!({"name": name}))
                .await
                .status(),
            StatusCode::CREATED
        );
    }

    async fn queue(&self, namespace: &str, name: &str) {
        assert_eq!(
            self.post(
                &format!("/v1/namespaces/{namespace}/queues"),
                json!({"name":name})
            )
            .await
            .status(),
            StatusCode::CREATED,
        );
    }

    async fn stop(self) {
        self.state.shutdown.cancel();
        timeout(TEST_TIMEOUT, self.server.shutdown()).await.unwrap();
        drop(self.state);
        drop(self.store);
        timeout(TEST_TIMEOUT, self.worker.join())
            .await
            .unwrap()
            .unwrap();
    }
}

const DEMO_PUBLISH: &str = "/v1/namespaces/demo/publish";

async fn assert_api_error(response: Response, status: StatusCode, code: &str) -> Value {
    assert_eq!(response.status(), status);
    assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
    if status == StatusCode::UNAUTHORIZED {
        assert_eq!(response.headers()[header::WWW_AUTHENTICATE], "Bearer");
    }
    let error: Value = response.json().await.unwrap();
    assert_eq!(error["code"], code);
    assert!(
        error["message"]
            .as_str()
            .is_some_and(|message| !message.is_empty())
    );
    assert_eq!(error.as_object().unwrap().len(), 2);
    error
}

#[tokio::test]
async fn broker_api_manages_namespaces_and_lists_resources() {
    const NAMESPACES: &str = "/v1/namespaces";
    const QUEUES: &str = "/v1/namespaces/demo/queues";
    const TOPICS: &str = "/v1/namespaces/demo/topics";

    let directory = tempfile::tempdir().unwrap();
    let broker = HttpBroker::start(&directory.path().join("spool.db")).await;
    assert_api_error(
        broker
            .client
            .get(broker.url(NAMESPACES))
            .send()
            .await
            .unwrap(),
        StatusCode::UNAUTHORIZED,
        "unauthorized",
    )
    .await;
    assert_api_error(
        broker.post(QUEUES, json!({"name": "jobs"})).await,
        StatusCode::NOT_FOUND,
        "namespace_not_found",
    )
    .await;
    let demo = json!({"name": "demo"});
    let created = broker.post(NAMESPACES, demo.clone()).await;
    assert_eq!(created.status(), StatusCode::CREATED);
    assert_eq!(created.headers()[header::CACHE_CONTROL], "no-store");
    assert_eq!(created.json::<Value>().await.unwrap(), demo);
    assert_api_error(
        broker.post(NAMESPACES, demo.clone()).await,
        StatusCode::CONFLICT,
        "namespace_already_exists",
    )
    .await;
    assert_api_error(
        broker
            .request(Method::GET, "/v1/namespaces/missing")
            .send()
            .await
            .unwrap(),
        StatusCode::NOT_FOUND,
        "namespace_not_found",
    )
    .await;
    assert_api_error(
        broker
            .request(Method::GET, "/v1/namespaces/missing/topics")
            .send()
            .await
            .unwrap(),
        StatusCode::NOT_FOUND,
        "namespace_not_found",
    )
    .await;
    broker.namespace("analytics").await;
    broker.queue("demo", "jobs").await;
    broker.queue("demo", "exports").await;
    assert_eq!(
        broker.post(TOPICS, json!({"name": "work"})).await.status(),
        StatusCode::CREATED
    );

    for (route, expected) in [
        ("/v1/namespaces/demo", demo),
        (
            "/v1/namespaces?limit=1",
            json!({"items": [{"name": "analytics"}], "nextAfter": "analytics"}),
        ),
        (
            "/v1/namespaces?after=analytics&limit=1",
            json!({"items": [{"name": "demo"}], "nextAfter": null}),
        ),
        (
            "/v1/namespaces/demo/queues?limit=1",
            json!({"items": [{"name": "exports"}], "nextAfter": "exports"}),
        ),
        (
            "/v1/namespaces/demo/queues?after=exports",
            json!({"items": [{"name": "jobs"}], "nextAfter": null}),
        ),
        (
            TOPICS,
            json!({"items": [{"name": "work"}], "nextAfter": null}),
        ),
    ] {
        let response = broker.request(Method::GET, route).send().await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
        assert_eq!(response.json::<Value>().await.unwrap(), expected);
    }
    for query in [
        "after=Invalid",
        "after=",
        "limit=0",
        "limit=101",
        "limit=abc",
        "limit=1&limit=2",
        "offset=1",
    ] {
        let response = broker
            .request(Method::GET, &format!("{NAMESPACES}?{query}"))
            .send()
            .await
            .unwrap();
        assert_api_error(response, StatusCode::BAD_REQUEST, "invalid_request").await;
    }
    broker.stop().await;
}

#[tokio::test]
async fn broker_api_protects_operations_and_bounds_request_bodies() {
    let directory = tempfile::tempdir().unwrap();
    let db = directory.path().join("spool.db");
    let broker = HttpBroker::start(&db).await;
    broker.namespace("demo").await;
    broker.queue("demo", "jobs").await;
    assert_eq!(
        broker
            .client
            .get(broker.url("/livez"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    for request in [
        broker.client.post(broker.url(DEMO_PUBLISH)),
        broker
            .client
            .post(broker.url(DEMO_PUBLISH))
            .bearer_auth("incorrect"),
        broker
            .request(Method::POST, DEMO_PUBLISH)
            .header(header::AUTHORIZATION, format!("Bearer {TEST_TOKEN}")),
    ] {
        assert_api_error(
            request.json(&valid_publish()).send().await.unwrap(),
            StatusCode::UNAUTHORIZED,
            "unauthorized",
        )
        .await;
    }
    for (content_type, data, status, code) in [
        (
            "application/json",
            " ".repeat(512 * 1024 + 1),
            StatusCode::PAYLOAD_TOO_LARGE,
            "payload_too_large",
        ),
        (
            "application/json",
            "{invalid".into(),
            StatusCode::BAD_REQUEST,
            "invalid_request",
        ),
        (
            "text/plain",
            valid_publish().to_string(),
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "unsupported_media_type",
        ),
    ] {
        let response = broker
            .request(Method::POST, DEMO_PUBLISH)
            .header(header::CONTENT_TYPE, content_type)
            .body(data)
            .send()
            .await
            .unwrap();
        assert_api_error(response, status, code).await;
    }

    let connection = rusqlite::Connection::open(&db).unwrap();
    let message_count = || {
        connection
            .query_row("SELECT COUNT(*) FROM messages", [], |row| {
                row.get::<_, i64>(0)
            })
            .unwrap()
    };
    assert_eq!(message_count(), 0);
    connection
        .execute_batch(
            "CREATE TRIGGER fail_publish BEFORE INSERT ON messages
         BEGIN SELECT RAISE(ABORT, 'private database diagnostic'); END;",
        )
        .unwrap();
    let error = assert_api_error(
        broker.post(DEMO_PUBLISH, valid_publish()).await,
        StatusCode::INTERNAL_SERVER_ERROR,
        "internal_error",
    )
    .await;
    assert!(!error.to_string().contains("private database diagnostic"));
    assert!(!error.to_string().contains(TEST_TOKEN));
    assert_eq!(message_count(), 0);

    connection
        .execute_batch("DROP TRIGGER fail_publish")
        .unwrap();
    let response = broker.post(DEMO_PUBLISH, valid_publish()).await;
    assert_eq!(response.status(), StatusCode::CREATED);
    assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
    assert_eq!(message_count(), 1);
    broker.stop().await;
}

#[tokio::test]
async fn broker_api_creates_resources_and_rejects_scope_conflicts() {
    let directory = tempfile::tempdir().unwrap();
    let broker = HttpBroker::start(&directory.path().join("spool.db")).await;
    broker.namespace("demo").await;
    broker.queue("demo", "jobs").await;
    broker.namespace("other").await;
    broker.queue("other", "jobs").await;
    assert_api_error(
        broker
            .post("/v1/namespaces/demo/queues", json!({"name":"jobs"}))
            .await,
        StatusCode::CONFLICT,
        "resource_already_exists",
    )
    .await;

    let topics = "/v1/namespaces/demo/topics";
    let status = broker.post(topics, json!({"name":"work"})).await;
    assert_eq!(status.status(), StatusCode::CREATED);
    assert_eq!(
        status.json::<Value>().await.unwrap(),
        json!({"name":"work"})
    );
    assert_api_error(
        broker.post(topics, json!({"name":"work"})).await,
        StatusCode::CONFLICT,
        "resource_already_exists",
    )
    .await;

    let subscriptions = "/v1/namespaces/demo/topics/work/subscriptions";
    let audit = json!({"name":"audit","filters":["work.*"]});
    let notifications =
        json!({"name":"notifications","filters":["work.completed","work.check_requested"]});
    for request in [&audit, &notifications] {
        let response = broker.post(subscriptions, request.clone()).await;
        assert_eq!(response.status(), StatusCode::CREATED);
        assert_eq!(response.json::<Value>().await.unwrap(), *request);
    }
    assert_api_error(
        broker.post(subscriptions, audit.clone()).await,
        StatusCode::CONFLICT,
        "resource_already_exists",
    )
    .await;
    assert_api_error(
        broker
            .post(
                subscriptions,
                json!({"name":"invalid","filters":["work.*.completed"]}),
            )
            .await,
        StatusCode::BAD_REQUEST,
        "invalid_request",
    )
    .await;
    assert_api_error(
        broker
            .post(
                "/v1/namespaces/other/topics/work/subscriptions",
                audit.clone(),
            )
            .await,
        StatusCode::NOT_FOUND,
        "topic_not_found",
    )
    .await;
    let response = broker
        .request(Method::GET, subscriptions)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.json::<Value>().await.unwrap(),
        json!({"subscriptions":[audit,notifications]})
    );
    broker.stop().await;
}

#[tokio::test]
async fn broker_api_publishes_binary_messages_and_reuses_receipts() {
    let directory = tempfile::tempdir().unwrap();
    let db = directory.path().join("spool.db");
    let broker = HttpBroker::start(&db).await;
    broker.namespace("demo").await;
    broker.queue("demo", "jobs").await;
    let mut request = valid_publish();
    request["deduplicationKey"] = json!("stable-key");
    request["ttlMs"] = json!(60_000);
    let response = broker.post(DEMO_PUBLISH, request.clone()).await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let original: Value = response.json().await.unwrap();
    assert_eq!(original["outcome"], "created");
    assert_eq!(original["deliveryCount"], 1);
    assert!(original["acceptedAtUnixMs"].as_i64().unwrap() > 0);
    let id = original["messageId"].as_str().unwrap();
    let connection = rusqlite::Connection::open(&db).unwrap();
    let payload: Vec<u8> = connection
        .query_row(
            "SELECT payload FROM messages WHERE id = ?1",
            [id.parse::<i64>().unwrap()],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(payload, [0, 1, 255, 128]);
    drop(connection);

    let mut existing = original;
    existing["outcome"] = json!("existing");
    let response = broker.post(DEMO_PUBLISH, request.clone()).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.json::<Value>().await.unwrap(), existing);
    broker.stop().await;

    let broker = HttpBroker::start(&db).await;
    let response = broker.post(DEMO_PUBLISH, request.clone()).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.json::<Value>().await.unwrap(), existing);
    for (field, value) in [("payloadBase64", json!("AA==")), ("ttlMs", json!(120_000))] {
        let mut conflict = request.clone();
        conflict[field] = value;
        assert_api_error(
            broker.post(DEMO_PUBLISH, conflict).await,
            StatusCode::CONFLICT,
            "deduplication_conflict",
        )
        .await;
    }
    let connection = rusqlite::Connection::open(&db).unwrap();
    let counts: (i64, i64) = connection
        .query_row(
            "SELECT (SELECT COUNT(*) FROM messages), (SELECT COUNT(*) FROM deliveries)",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(counts, (1, 1));
    broker.stop().await;
}

const DEMO_RECEIVE: &str = "/v1/namespaces/demo/receive";
const DEMO_DLQ: &str = "/v1/namespaces/demo/dead-letters/query";

fn queue_query() -> Value {
    json!({"target":{"kind":"queue","name":"jobs"}})
}

async fn ok_json(response: Response, status: StatusCode) -> Value {
    assert_eq!(response.status(), status);
    assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
    response.json().await.unwrap()
}

fn settlement_path(namespace: &str, id: &str, operation: &str) -> String {
    format!("/v1/namespaces/{namespace}/deliveries/{id}/{operation}")
}

#[tokio::test]
async fn broker_api_receives_renews_and_completes_delivery() {
    let directory = tempfile::tempdir().unwrap();
    let broker = HttpBroker::start(&directory.path().join("spool.db")).await;
    broker.namespace("demo").await;
    broker.queue("demo", "jobs").await;
    let mut message = valid_publish();
    message["ttlMs"] = json!(10_000);
    message["correlationId"] = json!("test-correlation");
    message["deduplicationKey"] = json!("consumer-test");
    message["headers"] = json!([["source", "integration"]]);
    let published = ok_json(
        broker.post(DEMO_PUBLISH, message.clone()).await,
        StatusCode::CREATED,
    )
    .await;
    let batch = ok_json(
        broker.post(DEMO_RECEIVE, queue_query()).await,
        StatusCode::OK,
    )
    .await;
    assert_eq!(batch["deliveries"].as_array().unwrap().len(), 1);
    let delivery = &batch["deliveries"][0];
    let id = delivery["deliveryId"].as_str().unwrap();
    assert!(id.parse::<i64>().unwrap() > 0);
    assert_eq!(delivery["attemptCount"], 1);
    let mut expected = message;
    expected["messageId"] = published["messageId"].clone();
    expected["acceptedAtUnixMs"] = published["acceptedAtUnixMs"].clone();
    assert_eq!(delivery["message"], expected);
    assert_eq!(
        STANDARD
            .decode(delivery["message"]["payloadBase64"].as_str().unwrap())
            .unwrap(),
        [0, 1, 255, 128]
    );
    let lease = &delivery["lease"];
    let token = lease["token"].as_str().unwrap();
    assert!(LeaseToken::try_from_wire(token).is_ok());
    let expiration = published["acceptedAtUnixMs"].as_i64().unwrap() + 10_000;
    assert_eq!(lease["expiresAtUnixMs"], expiration);
    let valid = json!({"leaseToken": token});
    let renew_path = settlement_path("demo", id, "renew");
    assert_eq!(
        ok_json(
            broker.post(&renew_path, valid.clone()).await,
            StatusCode::OK
        )
        .await,
        *lease
    );

    let complete_path = settlement_path("demo", id, "complete");
    assert_api_error(
        broker
            .post(&complete_path, json!({"leaseToken":"invalid"}))
            .await,
        StatusCode::BAD_REQUEST,
        "invalid_lease_token",
    )
    .await;
    assert_api_error(
        broker
            .post(
                &complete_path,
                json!({"leaseToken":LeaseToken::generate().to_wire_string()}),
            )
            .await,
        StatusCode::CONFLICT,
        "lease_lost",
    )
    .await;
    assert_api_error(
        broker
            .post(&settlement_path("other", id, "complete"), valid.clone())
            .await,
        StatusCode::CONFLICT,
        "lease_lost",
    )
    .await;
    let completed = broker.post(&complete_path, valid.clone()).await;
    assert_eq!(completed.status(), StatusCode::NO_CONTENT);
    assert_eq!(completed.headers()[header::CACHE_CONTROL], "no-store");
    assert!(completed.bytes().await.unwrap().is_empty());
    assert_api_error(
        broker.post(&complete_path, valid).await,
        StatusCode::CONFLICT,
        "lease_lost",
    )
    .await;
    assert_eq!(
        ok_json(
            broker.post(DEMO_RECEIVE, queue_query()).await,
            StatusCode::OK
        )
        .await,
        json!({"deliveries":[]})
    );
    broker.stop().await;
}

#[tokio::test]
async fn consumer_dead_letter_is_terminal_only_for_the_leased_subscription() {
    let dir = tempfile::tempdir().unwrap();
    let broker = HttpBroker::start(&dir.path().join("store.db")).await;
    broker.namespace("demo").await;
    let topics = "/v1/namespaces/demo/topics";
    assert_eq!(
        broker.post(topics, json!({"name":"work"})).await.status(),
        StatusCode::CREATED
    );
    for name in ["audit", "mail"] {
        let response = broker
            .post(
                &format!("{topics}/work/subscriptions"),
                json!({"name":name, "filters":["jobs.*"]}),
            )
            .await;
        assert_eq!(response.status(), StatusCode::CREATED);
    }
    let mut publication = valid_publish();
    publication["target"] = json!({"kind":"topic","name":"work"});
    let receipt = ok_json(
        broker.post(DEMO_PUBLISH, publication).await,
        StatusCode::CREATED,
    )
    .await;
    assert_eq!(receipt["deliveryCount"], 2);
    let query = |name| json!({"target":{"kind":"subscription","topic":"work","subscription":name}});
    let first = ok_json(
        broker.post(DEMO_RECEIVE, query("audit")).await,
        StatusCode::OK,
    )
    .await;
    let delivery = &first["deliveries"][0];
    let id = delivery["deliveryId"].as_str().unwrap();
    let token = json!({"leaseToken":delivery["lease"]["token"]});
    let path = settlement_path("demo", id, "dead-letter");
    let rejected = broker.post(&path, token.clone()).await;
    assert_eq!(rejected.status(), StatusCode::NO_CONTENT);
    assert_eq!(rejected.headers()[header::CACHE_CONTROL], "no-store");
    assert!(rejected.bytes().await.unwrap().is_empty());
    for action in ["dead-letter", "renew", "abandon", "complete"] {
        assert_api_error(
            broker
                .post(&settlement_path("demo", id, action), token.clone())
                .await,
            StatusCode::CONFLICT,
            "lease_lost",
        )
        .await;
    }
    let letters = ok_json(broker.post(DEMO_DLQ, query("audit")).await, StatusCode::OK).await;
    let letter = &letters["deadLetters"][0];
    assert_eq!(letter["deliveryId"], id);
    assert_eq!(letter["attemptCount"], 1);
    assert_eq!(letter["reason"], "consumer_rejected");
    let audit = ok_json(
        broker.post(DEMO_RECEIVE, query("audit")).await,
        StatusCode::OK,
    )
    .await;
    assert_eq!(audit["deliveries"], json!([]));
    let mail = ok_json(
        broker.post(DEMO_RECEIVE, query("mail")).await,
        StatusCode::OK,
    )
    .await;
    assert_eq!(
        mail["deliveries"][0]["message"]["messageId"],
        receipt["messageId"]
    );
    assert_eq!(mail["deliveries"][0]["attemptCount"], 1);
    broker.stop().await;
}

#[tokio::test]
async fn broker_api_abandons_deliveries_and_lists_dead_letters() {
    use rusqlite::{Connection, params};
    use std::time::SystemTime;

    let directory = tempfile::tempdir().unwrap();
    let db = directory.path().join("spool.db");
    let broker = HttpBroker::start(&db).await;
    broker.namespace("demo").await;
    broker.queue("demo", "jobs").await;
    broker.namespace("other").await;
    broker.queue("other", "jobs").await;
    let publication = ok_json(
        broker.post(DEMO_PUBLISH, valid_publish()).await,
        StatusCode::CREATED,
    )
    .await;
    let first = ok_json(
        broker.post(DEMO_RECEIVE, queue_query()).await,
        StatusCode::OK,
    )
    .await;
    let id = first["deliveries"][0]["deliveryId"].as_str().unwrap();
    let sql_id = id.parse::<i64>().unwrap();
    let token = first["deliveries"][0]["lease"]["token"].as_str().unwrap();
    let abandon = settlement_path("demo", id, "abandon");
    let now_ms = || {
        i64::try_from(
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_millis(),
        )
        .unwrap()
    };
    let before = now_ms();
    assert_eq!(
        broker
            .post(&abandon, json!({"leaseToken":token}))
            .await
            .status(),
        StatusCode::NO_CONTENT
    );
    let after = now_ms();
    let conn = Connection::open(&db).unwrap();
    let (state, attempts, next): (String, i64, i64) = conn
        .query_row(
            "SELECT state, attempt_count, available_at_unix_ms FROM deliveries WHERE id = ?1",
            [sql_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!((state.as_str(), attempts), ("available", 1));
    assert!((before + 1_000..=after + 1_000).contains(&next));
    conn.execute(
        "UPDATE deliveries SET available_at_unix_ms = 0 WHERE id = ?1",
        [sql_id],
    )
    .unwrap();

    let second = ok_json(
        broker.post(DEMO_RECEIVE, queue_query()).await,
        StatusCode::OK,
    )
    .await;
    let retried = &second["deliveries"][0];
    assert_eq!(retried["deliveryId"], id);
    assert_eq!(retried["attemptCount"], 2);
    let second_token = retried["lease"]["token"].as_str().unwrap();
    assert_ne!(second_token, token);
    assert_api_error(
        broker.post(&abandon, json!({"leaseToken":token})).await,
        StatusCode::CONFLICT,
        "lease_lost",
    )
    .await;
    assert_eq!(
        broker
            .post(&abandon, json!({"leaseToken":second_token}))
            .await
            .status(),
        StatusCode::NO_CONTENT
    );
    conn.execute(
        "UPDATE deliveries SET available_at_unix_ms = 0, attempt_count = 4 WHERE id = ?1",
        [sql_id],
    )
    .unwrap();
    let final_attempt = ok_json(
        broker.post(DEMO_RECEIVE, queue_query()).await,
        StatusCode::OK,
    )
    .await;
    let final_delivery = &final_attempt["deliveries"][0];
    assert_eq!(final_delivery["attemptCount"], 5);
    assert_eq!(
        broker
            .post(
                &abandon,
                json!({"leaseToken":final_delivery["lease"]["token"]})
            )
            .await
            .status(),
        StatusCode::NO_CONTENT
    );

    let mut expiring = valid_publish();
    expiring["ttlMs"] = json!(1_000);
    let created = ok_json(
        broker.post(DEMO_PUBLISH, expiring).await,
        StatusCode::CREATED,
    )
    .await;
    let expired_id = created["messageId"]
        .as_str()
        .unwrap()
        .parse::<i64>()
        .unwrap();
    conn.execute(
        "UPDATE messages SET accepted_at_unix_ms = 1, acceptance_expires_at_unix_ms = 1001 WHERE id = ?1",
        [expired_id],
    )
    .unwrap();
    conn.execute(
        "UPDATE deliveries SET available_at_unix_ms = 1 WHERE message_id = ?1",
        [expired_id],
    )
    .unwrap();
    let unexpired_view = ok_json(broker.post(DEMO_DLQ, queue_query()).await, StatusCode::OK).await;
    assert_eq!(unexpired_view["deadLetters"].as_array().unwrap().len(), 1);
    assert_eq!(
        ok_json(
            broker.post(DEMO_RECEIVE, queue_query()).await,
            StatusCode::OK
        )
        .await,
        json!({"deliveries":[]})
    );
    let dlq = ok_json(broker.post(DEMO_DLQ, queue_query()).await, StatusCode::OK).await;
    let letters = dlq["deadLetters"].as_array().unwrap();
    assert_eq!(letters.len(), 2);
    let expired = letters
        .iter()
        .find(|letter| letter["reason"] == "ttl_expired")
        .unwrap();
    assert_eq!(expired["attemptCount"], 0);
    assert_eq!(expired["message"]["ttlMs"], 1_000);
    assert_eq!(expired["message"]["messageId"], created["messageId"]);
    let exhausted = letters
        .iter()
        .find(|letter| letter["reason"] == "max_attempts")
        .unwrap();
    assert_eq!(exhausted["attemptCount"], 5);
    assert_eq!(exhausted["deliveryId"], id);
    assert_eq!(exhausted["message"]["messageId"], publication["messageId"]);
    assert_eq!(exhausted["message"]["payloadBase64"], "AAH/gA==");
    assert!(exhausted.get("lease").is_none());
    let timestamp: i64 = conn
        .query_row(
            "SELECT dead_lettered_at_unix_ms FROM deliveries WHERE id = ?1",
            params![sql_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(exhausted["deadLetteredAtUnixMs"], timestamp);
    assert_eq!(
        ok_json(
            broker
                .post("/v1/namespaces/other/dead-letters/query", queue_query())
                .await,
            StatusCode::OK
        )
        .await,
        json!({"deadLetters":[]})
    );
    broker.stop().await;
}

async fn wait_for_permits(slots: &tokio::sync::Semaphore, available: usize) {
    timeout(Duration::from_secs(2), async {
        while slots.available_permits() != available {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("consumer slots reached expected occupancy");
}

#[tokio::test]
async fn broker_api_wakes_waiting_consumers_and_releases_capacity() {
    use tokio::{io::AsyncWriteExt, net::TcpStream, task::JoinSet};

    let directory = tempfile::tempdir().unwrap();
    let broker = HttpBroker::start(&directory.path().join("spool.db")).await;
    broker.namespace("demo").await;
    broker.queue("demo", "jobs").await;
    let mut waiters = JoinSet::new();
    let mut query = queue_query();
    query["waitMs"] = json!(3_000);
    for _ in 0..8 {
        let request = broker.request(Method::POST, DEMO_RECEIVE).json(&query);
        waiters.spawn(async move { ok_json(request.send().await.unwrap(), StatusCode::OK).await });
    }
    wait_for_permits(&broker.state.consumer_slots, 0).await;
    for route in [DEMO_RECEIVE, DEMO_DLQ] {
        assert_api_error(
            broker.post(route, queue_query()).await,
            StatusCode::TOO_MANY_REQUESTS,
            "consumer_capacity_exhausted",
        )
        .await;
    }
    let created = ok_json(
        broker.post(DEMO_PUBLISH, valid_publish()).await,
        StatusCode::CREATED,
    )
    .await;
    let mut received = Vec::new();
    while let Some(batch) = timeout(TEST_TIMEOUT, waiters.join_next()).await.unwrap() {
        received.extend(
            batch.unwrap()["deliveries"]
                .as_array()
                .unwrap()
                .iter()
                .cloned(),
        );
    }
    assert_eq!(received.len(), 1);
    assert_eq!(received[0]["message"]["messageId"], created["messageId"]);
    assert_eq!(broker.state.consumer_slots.available_permits(), 8);
    for (route, key, value) in [
        (DEMO_RECEIVE, "limit", 17),
        (DEMO_RECEIVE, "waitMs", 30_001),
        (DEMO_DLQ, "limit", 17),
    ] {
        let mut request = queue_query();
        request[key] = json!(value);
        assert_api_error(
            broker.post(route, request).await,
            StatusCode::BAD_REQUEST,
            "invalid_request",
        )
        .await;
    }

    let endpoint = &broker.server.endpoint;
    let address = (endpoint.host_str().unwrap(), endpoint.port().unwrap());
    let mut socket = TcpStream::connect(address).await.unwrap();
    query["waitMs"] = json!(30_000);
    let body = query.to_string();
    let request = format!(
        "POST {DEMO_RECEIVE} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {TEST_TOKEN}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    socket.write_all(request.as_bytes()).await.unwrap();
    wait_for_permits(&broker.state.consumer_slots, 7).await;
    drop(socket);
    wait_for_permits(&broker.state.consumer_slots, 8).await;

    broker.state.shutdown.cancel();
    assert_api_error(
        broker.post(DEMO_RECEIVE, queue_query()).await,
        StatusCode::SERVICE_UNAVAILABLE,
        "broker_shutting_down",
    )
    .await;
    broker.stop().await;
}

#[tokio::test]
async fn bounded_recovery_resumes_http_long_poll_without_a_notification() {
    let directory = tempfile::tempdir().unwrap();
    let db = directory.path().join("spool.db");
    let broker = HttpBroker::start(&db).await;
    broker.namespace("demo").await;
    broker.queue("demo", "jobs").await;
    for _ in 0..65 {
        assert_eq!(
            broker.post(DEMO_PUBLISH, valid_publish()).await.status(),
            StatusCode::CREATED
        );
    }
    // Expired final leases followed by one retry whose original backoff is already over.
    let conn = rusqlite::Connection::open(&db).unwrap();
    conn.execute(
        "UPDATE deliveries SET state='leased', lease_token=zeroblob(16),
        lease_owner_application='old-worker', available_at_unix_ms=1, lease_expires_at_unix_ms=2,
        attempt_count=CASE WHEN id=(SELECT max(id) FROM deliveries) THEN 1 ELSE 5 END",
        [],
    )
    .unwrap();
    let mut query = queue_query();
    query["waitMs"] = json!(30_000);
    let batch = timeout(TEST_TIMEOUT, async {
        ok_json(broker.post(DEMO_RECEIVE, query).await, StatusCode::OK).await
    })
    .await
    .unwrap();
    let deliveries = batch["deliveries"].as_array().unwrap();
    assert_eq!(deliveries.len(), 1);
    assert_eq!(deliveries[0]["attemptCount"], 2);
    let dead: i64 = conn.query_row("SELECT count(*) FROM deliveries WHERE state='dead_lettered' AND dead_letter_reason='max_attempts'", [], |r| r.get(0)).unwrap();
    assert_eq!(dead, 64);
    broker.stop().await;
}
