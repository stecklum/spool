use crate::broker::security::ApiKey;

use super::*;

const DEMO_KEYS: &str = "/v1/namespaces/demo/api-keys";
const APPLICATION: &str = "export-worker";

struct TestApiKey {
    id: String,
    value: String,
}

impl TestApiKey {
    fn revoke_path(&self) -> String {
        format!("{DEMO_KEYS}/{}/revoke", self.id)
    }
}

async fn issue(broker: &HttpBroker) -> TestApiKey {
    let issued = ok_json(
        broker
            .post(DEMO_KEYS, json!({"application": APPLICATION}))
            .await,
        StatusCode::CREATED,
    )
    .await;
    assert_eq!(issued.as_object().unwrap().len(), 6);
    assert_eq!(issued["namespace"], "demo");
    assert_eq!(issued["application"], APPLICATION);
    assert!(issued["createdAtUnixMs"].as_i64().unwrap() > 0);
    assert!(issued["revokedAtUnixMs"].is_null());
    let value = issued["apiKey"].as_str().unwrap().to_owned();
    let id = issued["keyId"].as_str().unwrap().to_owned();
    assert_eq!(
        ApiKey::try_from_wire(&value).unwrap().id().to_wire_string(),
        id
    );
    TestApiKey { id, value }
}

fn key_request(
    broker: &HttpBroker,
    credential: &str,
    method: Method,
    route: &str,
) -> reqwest::RequestBuilder {
    broker
        .client
        .request(method, broker.url(route))
        .bearer_auth(credential)
}

async fn key_post(broker: &HttpBroker, credential: &str, route: &str, body: Value) -> Response {
    key_request(broker, credential, Method::POST, route)
        .json(&body)
        .send()
        .await
        .unwrap()
}

async fn revoke(broker: &HttpBroker, key: &TestApiKey) {
    let response = broker
        .request(Method::POST, &key.revoke_path())
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
}

#[tokio::test]
async fn broker_api_authenticates_bootstrap_and_api_key_credentials() {
    let directory = tempfile::tempdir().unwrap();
    let broker = HttpBroker::start(&directory.path().join("spool.db")).await;
    broker.namespace("demo").await;
    broker.queue("demo", "jobs").await;
    let key = issue(&broker).await;

    assert_eq!(
        broker.post(DEMO_PUBLISH, valid_publish()).await.status(),
        StatusCode::CREATED
    );
    assert_eq!(
        key_post(&broker, &key.value, DEMO_PUBLISH, valid_publish())
            .await
            .status(),
        StatusCode::CREATED
    );
    let response = broker
        .client
        .post(broker.url(DEMO_RECEIVE))
        .json(&queue_query())
        .send()
        .await
        .unwrap();
    let expected = assert_api_error(response, StatusCode::UNAUTHORIZED, "unauthorized").await;

    let unrelated = ApiKey::generate().unwrap().to_wire_string();
    let (_, wrong_secret) = unrelated.rsplit_once('.').unwrap();
    let wrong_secret = format!("spool_k1.{}.{wrong_secret}", key.id);
    let wrong_version = key.value.replacen("spool_k1.", "spool_k2.", 1);
    for invalid in [&wrong_secret, &unrelated, &wrong_version, &"0".repeat(64)] {
        let response = key_post(&broker, invalid, DEMO_RECEIVE, queue_query()).await;
        assert_eq!(
            assert_api_error(response, StatusCode::UNAUTHORIZED, "unauthorized").await,
            expected
        );
    }

    let mut headers = reqwest::header::HeaderMap::new();
    headers.append(
        header::AUTHORIZATION,
        format!("Bearer {TEST_TOKEN}").parse().unwrap(),
    );
    headers.append(
        header::AUTHORIZATION,
        format!("Bearer {}", key.value).parse().unwrap(),
    );
    let response = broker
        .client
        .post(broker.url(DEMO_RECEIVE))
        .headers(headers)
        .json(&queue_query())
        .send()
        .await
        .unwrap();
    assert_eq!(
        assert_api_error(response, StatusCode::UNAUTHORIZED, "unauthorized").await,
        expected
    );
    revoke(&broker, &key).await;
    let response = key_post(&broker, &key.value, DEMO_RECEIVE, queue_query()).await;
    assert_eq!(
        assert_api_error(response, StatusCode::UNAUTHORIZED, "unauthorized").await,
        expected
    );
    broker.stop().await;
}

#[tokio::test]
async fn broker_api_restricts_api_keys_to_operational_namespace_access() {
    let directory = tempfile::tempdir().unwrap();
    let db = directory.path().join("spool.db");
    let broker = HttpBroker::start(&db).await;
    for namespace in ["demo", "other"] {
        broker.namespace(namespace).await;
        broker.queue(namespace, "jobs").await;
    }
    assert_eq!(
        broker
            .post("/v1/namespaces/demo/topics", json!({"name":"work"}))
            .await
            .status(),
        StatusCode::CREATED
    );
    let key = issue(&broker).await;
    assert_eq!(
        broker
            .post("/v1/namespaces/other/publish", valid_publish())
            .await
            .status(),
        StatusCode::CREATED
    );
    let foreign = ok_json(
        broker
            .post("/v1/namespaces/other/receive", queue_query())
            .await,
        StatusCode::OK,
    )
    .await;
    let foreign = &foreign["deliveries"][0];
    let foreign_id = foreign["deliveryId"].as_str().unwrap();
    let foreign_settlement = json!({"leaseToken": foreign["lease"]["token"]});

    let connection = rusqlite::Connection::open(&db).unwrap();
    let snapshot = || {
        let counts = [
            "namespaces",
            "queues",
            "topics",
            "subscriptions",
            "api_keys",
            "messages",
            "deliveries",
        ]
        .map(|table| {
            connection
                .query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
                    row.get::<_, i64>(0)
                })
                .unwrap()
        });
        let foreign_state = connection.query_row(
            "SELECT state, lease_token, lease_expires_at_unix_ms FROM deliveries WHERE namespace = 'other' AND id = ?1",
            [foreign_id.parse::<i64>().unwrap()],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?, row.get::<_, i64>(2)?)),
        ).unwrap();
        let revoked_at: Option<i64> = connection
            .query_row(
                "SELECT revoked_at_unix_ms FROM api_keys WHERE id = ?1",
                [&key.id],
                |row| row.get(0),
            )
            .unwrap();
        (counts, foreign_state, revoked_at)
    };
    let before = snapshot();
    for namespace in ["other", "missing"] {
        let prefix = format!("/v1/namespaces/{namespace}");
        for (route, body) in [("publish", valid_publish()), ("receive", queue_query())] {
            let response = key_post(&broker, &key.value, &format!("{prefix}/{route}"), body).await;
            assert_api_error(response, StatusCode::FORBIDDEN, "forbidden").await;
        }
        for operation in ["complete", "renew", "abandon", "dead-letter"] {
            let path = settlement_path(namespace, foreign_id, operation);
            let response = key_post(&broker, &key.value, &path, foreign_settlement.clone()).await;
            assert_api_error(response, StatusCode::FORBIDDEN, "forbidden").await;
        }
    }

    let subscriptions = "/v1/namespaces/demo/topics/work/subscriptions";
    for (route, body) in [
        ("/v1/namespaces", json!({"name":"extra"})),
        ("/v1/namespaces/demo/queues", json!({"name":"extra"})),
        ("/v1/namespaces/demo/topics", json!({"name":"extra"})),
        (subscriptions, json!({"name":"audit", "filters":["work.*"]})),
        (DEMO_KEYS, json!({"application":"extra"})),
        (DEMO_DLQ, queue_query()),
    ] {
        assert_api_error(
            key_post(&broker, &key.value, route, body).await,
            StatusCode::FORBIDDEN,
            "forbidden",
        )
        .await;
    }
    for route in [
        "/v1/namespaces",
        "/v1/namespaces/demo",
        "/v1/namespaces/demo/queues",
        "/v1/namespaces/demo/topics",
        subscriptions,
        DEMO_KEYS,
    ] {
        let response = key_request(&broker, &key.value, Method::GET, route)
            .send()
            .await
            .unwrap();
        assert_api_error(response, StatusCode::FORBIDDEN, "forbidden").await;
    }
    let response = key_request(&broker, &key.value, Method::POST, &key.revoke_path())
        .send()
        .await
        .unwrap();
    assert_api_error(response, StatusCode::FORBIDDEN, "forbidden").await;
    assert_eq!(snapshot(), before);

    for operation in ["abandon", "complete", "dead-letter"] {
        assert_eq!(
            key_post(&broker, &key.value, DEMO_PUBLISH, valid_publish())
                .await
                .status(),
            StatusCode::CREATED
        );
        let batch = ok_json(
            key_post(&broker, &key.value, DEMO_RECEIVE, queue_query()).await,
            StatusCode::OK,
        )
        .await;
        let delivery = &batch["deliveries"][0];
        let id = delivery["deliveryId"].as_str().unwrap();
        let settlement = json!({"leaseToken": delivery["lease"]["token"]});
        let renewed = ok_json(
            key_post(
                &broker,
                &key.value,
                &settlement_path("demo", id, "renew"),
                settlement.clone(),
            )
            .await,
            StatusCode::OK,
        )
        .await;
        assert_eq!(renewed["token"], delivery["lease"]["token"]);
        assert_eq!(
            key_post(
                &broker,
                &key.value,
                &settlement_path("demo", id, operation),
                settlement
            )
            .await
            .status(),
            StatusCode::NO_CONTENT
        );
    }
    broker.stop().await;
}

#[tokio::test]
async fn broker_api_rotates_credentials_without_interrupting_application() {
    let directory = tempfile::tempdir().unwrap();
    let broker = HttpBroker::start(&directory.path().join("spool.db")).await;
    broker.namespace("demo").await;
    broker.queue("demo", "jobs").await;
    let old = issue(&broker).await;
    let published = ok_json(
        key_post(&broker, &old.value, DEMO_PUBLISH, valid_publish()).await,
        StatusCode::CREATED,
    )
    .await;
    let replacement = issue(&broker).await;
    assert_ne!(old.id, replacement.id);
    let batch = ok_json(
        key_post(&broker, &replacement.value, DEMO_RECEIVE, queue_query()).await,
        StatusCode::OK,
    )
    .await;
    let delivery = &batch["deliveries"][0];
    assert_eq!(delivery["message"]["messageId"], published["messageId"]);
    let complete = settlement_path("demo", delivery["deliveryId"].as_str().unwrap(), "complete");
    let lease = json!({"leaseToken": delivery["lease"]["token"]});
    revoke(&broker, &old).await;
    assert_api_error(
        key_post(&broker, &old.value, &complete, lease.clone()).await,
        StatusCode::UNAUTHORIZED,
        "unauthorized",
    )
    .await;
    assert_eq!(
        key_post(&broker, &replacement.value, &complete, lease)
            .await
            .status(),
        StatusCode::NO_CONTENT
    );

    let first_route = format!("{DEMO_KEYS}?limit=1");
    let first_page = ok_json(
        broker
            .request(Method::GET, &first_route)
            .send()
            .await
            .unwrap(),
        StatusCode::OK,
    )
    .await;
    assert_eq!(first_page["items"].as_array().unwrap().len(), 1);
    assert_eq!(first_page["nextAfter"], first_page["items"][0]["keyId"]);
    let second_route = format!(
        "{first_route}&after={}",
        first_page["nextAfter"].as_str().unwrap()
    );
    let second_page = ok_json(
        broker
            .request(Method::GET, &second_route)
            .send()
            .await
            .unwrap(),
        StatusCode::OK,
    )
    .await;
    assert_eq!(second_page["items"].as_array().unwrap().len(), 1);
    assert!(second_page["nextAfter"].is_null());
    let items = [&first_page["items"][0], &second_page["items"][0]];
    for item in items {
        assert_eq!(item.as_object().unwrap().len(), 5);
        assert_eq!(item["application"], APPLICATION);
        assert_eq!(item["namespace"], "demo");
        assert!(item.get("apiKey").is_none() && item.get("secretDigest").is_none());
    }
    let revoked = items.iter().find(|item| item["keyId"] == old.id).unwrap();
    let active = items
        .iter()
        .find(|item| item["keyId"] == replacement.id)
        .unwrap();
    assert!(
        revoked["revokedAtUnixMs"].as_i64().unwrap()
            >= revoked["createdAtUnixMs"].as_i64().unwrap()
    );
    assert!(active["revokedAtUnixMs"].is_null());
    revoke(&broker, &old).await;
    let final_list = ok_json(
        broker.request(Method::GET, DEMO_KEYS).send().await.unwrap(),
        StatusCode::OK,
    )
    .await;
    assert_eq!(
        final_list["items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|item| item["keyId"] == old.id)
            .unwrap(),
        *revoked
    );

    for (method, route, status, code) in [
        (
            Method::GET,
            format!("{DEMO_KEYS}?after=invalid"),
            StatusCode::BAD_REQUEST,
            "invalid_request",
        ),
        (
            Method::GET,
            format!("{DEMO_KEYS}?limit=101"),
            StatusCode::BAD_REQUEST,
            "invalid_request",
        ),
        (
            Method::POST,
            format!("{DEMO_KEYS}/invalid/revoke"),
            StatusCode::BAD_REQUEST,
            "invalid_request",
        ),
        (
            Method::POST,
            format!(
                "{DEMO_KEYS}/{}/revoke",
                ApiKey::generate().unwrap().id().to_wire_string()
            ),
            StatusCode::NOT_FOUND,
            "api_key_not_found",
        ),
        (
            Method::GET,
            "/v1/namespaces/missing/api-keys".into(),
            StatusCode::NOT_FOUND,
            "namespace_not_found",
        ),
    ] {
        let response = broker.request(method, &route).send().await.unwrap();
        assert_api_error(response, status, code).await;
    }
    broker.stop().await;
}

#[tokio::test]
async fn broker_api_fails_closed_when_authentication_is_unavailable() {
    let directory = tempfile::tempdir().unwrap();
    let db = directory.path().join("spool.db");
    let broker = HttpBroker::start(&db).await;
    broker.namespace("demo").await;
    broker.queue("demo", "jobs").await;
    let key = issue(&broker).await;
    let permits = broker
        .state
        .authentication_slots
        .clone()
        .try_acquire_many_owned(16)
        .unwrap();
    assert_eq!(broker.state.authentication_slots.available_permits(), 0);
    let response = key_post(&broker, &key.value, DEMO_PUBLISH, valid_publish()).await;
    assert_api_error(
        response,
        StatusCode::TOO_MANY_REQUESTS,
        "authentication_capacity_exhausted",
    )
    .await;
    let response = broker
        .request(Method::GET, "/v1/namespaces/demo")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    drop(permits);
    assert_eq!(
        key_post(&broker, &key.value, DEMO_PUBLISH, valid_publish())
            .await
            .status(),
        StatusCode::CREATED
    );

    let connection = rusqlite::Connection::open(&db).unwrap();
    connection.execute("DROP TABLE api_keys", []).unwrap();
    let response = key_post(&broker, &key.value, DEMO_PUBLISH, valid_publish()).await;
    assert_api_error(
        response,
        StatusCode::INTERNAL_SERVER_ERROR,
        "internal_error",
    )
    .await;
    let count: i64 = connection
        .query_row("SELECT count(*) FROM messages", [], |row| row.get(0))
        .unwrap();
    assert_eq!(count, 1);

    let server = TestServer::start(super::super::router(
        MessageStoreHandle::stopped_for_test(),
        test_token(),
        CancellationToken::new(),
        None,
        super::authorization_policy(super::OPERATIONAL_POLICY),
        Default::default(),
        Default::default(),
    ))
    .await;
    let response = broker
        .client
        .post(server.endpoint.join(DEMO_PUBLISH).unwrap())
        .bearer_auth(&key.value)
        .json(&valid_publish())
        .send()
        .await
        .unwrap();
    assert_api_error(
        response,
        StatusCode::SERVICE_UNAVAILABLE,
        "broker_unavailable",
    )
    .await;
    timeout(TEST_TIMEOUT, server.shutdown()).await.unwrap();
    broker.stop().await;
}

#[tokio::test]
async fn broker_api_revocation_preserves_inflight_request_contract() {
    let directory = tempfile::tempdir().unwrap();
    let broker = HttpBroker::start(&directory.path().join("spool.db")).await;
    broker.namespace("demo").await;
    broker.queue("demo", "jobs").await;
    let key = issue(&broker).await;
    let consumer_slots = broker.state.consumer_slots.available_permits();
    let mut receive = queue_query();
    receive["waitMs"] = json!(5_000);
    let request = key_request(&broker, &key.value, Method::POST, DEMO_RECEIVE).json(&receive);
    let waiting = tokio::spawn(async move { request.send().await.unwrap() });
    wait_for_permits(&broker.state.consumer_slots, consumer_slots - 1).await;
    assert_eq!(broker.state.authentication_slots.available_permits(), 16);
    revoke(&broker, &key).await;

    let response = key_post(&broker, &key.value, DEMO_RECEIVE, queue_query()).await;
    assert_api_error(response, StatusCode::UNAUTHORIZED, "unauthorized").await;
    let published = ok_json(
        broker.post(DEMO_PUBLISH, valid_publish()).await,
        StatusCode::CREATED,
    )
    .await;
    let batch = ok_json(
        timeout(TEST_TIMEOUT, waiting).await.unwrap().unwrap(),
        StatusCode::OK,
    )
    .await;
    assert_eq!(batch["deliveries"].as_array().unwrap().len(), 1);
    assert_eq!(
        batch["deliveries"][0]["message"]["messageId"],
        published["messageId"]
    );
    wait_for_permits(&broker.state.consumer_slots, consumer_slots).await;
    broker.stop().await;
}
