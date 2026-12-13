use std::sync::{Arc, atomic::AtomicBool};

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

use super::*;

async fn issue(broker: &HttpBroker, application: &str) -> String {
    ok_json(
        broker
            .post(
                "/v1/namespaces/demo/api-keys",
                json!({"application": application}),
            )
            .await,
        StatusCode::CREATED,
    )
    .await["apiKey"]
        .as_str()
        .unwrap()
        .to_owned()
}

fn delivery_snapshot(path: &Path) -> (i64, Vec<Vec<rusqlite::types::Value>>) {
    let db = rusqlite::Connection::open(path).unwrap();
    let messages = db
        .query_row("SELECT count(*) FROM messages", [], |row| row.get(0))
        .unwrap();
    let mut deliveries = db.prepare("SELECT * FROM deliveries ORDER BY id").unwrap();
    let columns = deliveries.column_count();
    let rows = deliveries
        .query_map([], |row| (0..columns).map(|index| row.get(index)).collect())
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    (messages, rows)
}

#[tokio::test]
async fn broker_api_enforces_publish_and_consume_resource_permissions() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("spool.db");
    let policy = authorization_policy(
        r#"
        [[applications]]
        namespace = "demo"
        application = "publisher"
        publish = ["queue:jobs", "topic:work"]
        [[applications]]
        namespace = "demo"
        application = "consumer"
        consume = ["queue:jobs", "subscription:work/audit"]
    "#,
    );
    let broker = HttpBroker::start_with_policy(&db, None, policy, |_| {}).await;
    broker.namespace("demo").await;
    for name in ["jobs", "billing"] {
        broker.queue("demo", name).await;
    }
    for name in ["work", "jobs"] {
        assert_eq!(
            broker
                .post("/v1/namespaces/demo/topics", json!({"name": name}))
                .await
                .status(),
            StatusCode::CREATED
        );
    }
    for name in ["audit", "reports"] {
        assert_eq!(
            broker
                .post(
                    "/v1/namespaces/demo/topics/work/subscriptions",
                    json!({"name": name, "filters": ["jobs.*"]})
                )
                .await
                .status(),
            StatusCode::CREATED
        );
    }
    let producer = issue(&broker, "publisher").await;
    let consumer = issue(&broker, "consumer").await;
    let unconfigured = issue(&broker, "unconfigured").await;
    let mut published = valid_publish();
    published["deduplicationKey"] = json!("reserved-key");
    assert_eq!(
        oauth2::post(&broker, &producer, DEMO_PUBLISH, published.clone())
            .await
            .status(),
        StatusCode::CREATED
    );
    let before = delivery_snapshot(&db);

    for (credential, route, request) in [
        (&consumer, DEMO_PUBLISH, published.clone()),
        (&unconfigured, DEMO_PUBLISH, published.clone()),
        (&producer, DEMO_RECEIVE, queue_query()),
        (
            &producer,
            "/v1/namespaces/unknown/publish",
            published.clone(),
        ),
    ] {
        assert_api_error(
            oauth2::post(&broker, credential, route, request).await,
            StatusCode::FORBIDDEN,
            "forbidden",
        )
        .await;
    }
    for target in [
        json!({"kind":"queue","name":"billing"}),
        json!({"kind":"queue","name":"missing"}),
        json!({"kind":"topic","name":"jobs"}),
    ] {
        let mut request = valid_publish();
        request["target"] = target;
        assert_api_error(
            oauth2::post(&broker, &producer, DEMO_PUBLISH, request).await,
            StatusCode::FORBIDDEN,
            "forbidden",
        )
        .await;
    }
    for subscription in ["reports", "missing"] {
        let request = json!({"target":{"kind":"subscription","topic":"work","subscription":subscription},"waitMs":0});
        assert_api_error(
            oauth2::post(&broker, &consumer, DEMO_RECEIVE, request).await,
            StatusCode::FORBIDDEN,
            "forbidden",
        )
        .await;
    }
    assert_eq!(delivery_snapshot(&db), before);
    assert_eq!(
        oauth2::post(&broker, &consumer, DEMO_RECEIVE, queue_query())
            .await
            .status(),
        StatusCode::OK
    );
    let mut topic = valid_publish();
    topic["target"] = json!({"kind":"topic","name":"work"});
    assert_eq!(
        oauth2::post(&broker, &producer, DEMO_PUBLISH, topic)
            .await
            .status(),
        StatusCode::CREATED
    );
    let allowed =
        json!({"target":{"kind":"subscription","topic":"work","subscription":"audit"},"waitMs":0});
    let received = ok_json(
        oauth2::post(&broker, &consumer, DEMO_RECEIVE, allowed).await,
        StatusCode::OK,
    )
    .await;
    assert_eq!(received["deliveries"].as_array().unwrap().len(), 1);
    broker.stop().await;
}

#[tokio::test]
async fn broker_api_binds_leases_to_application_identity() {
    use crate::broker::security::oauth2::{OAuth2Config, OAuth2Verifier, tests::CONFIG};

    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("spool.db");
    let server = oauth2::jwks_server(Arc::new(AtomicBool::new(false))).await;
    let bindings = CONFIG.replace("namespace = \"other\"", "namespace = \"demo\"");
    let verifier = OAuth2Verifier::load(OAuth2Config::for_loopback_test(
        &bindings,
        server.endpoint.clone(),
    ))
    .await
    .unwrap();
    let policy = authorization_policy(
        &OPERATIONAL_POLICY.replace("namespace = \"other\"", "namespace = \"demo\""),
    );
    let broker = HttpBroker::start_with_policy(&db, Some(Arc::new(verifier)), policy, |_| {}).await;
    broker.namespace("demo").await;
    broker.queue("demo", "jobs").await;
    let a1 = issue(&broker, "export-worker").await;
    let a2 = issue(&broker, "export-worker").await;
    let b = issue(&broker, "other-worker").await;
    let jwt_a = oauth2::token("service-account", "owner-a");
    let jwt_b = oauth2::token("other-account", "owner-b");
    assert_eq!(
        broker.post(DEMO_PUBLISH, valid_publish()).await.status(),
        StatusCode::CREATED
    );
    let direct = ok_json(
        oauth2::post(&broker, &a1, DEMO_RECEIVE, queue_query()).await,
        StatusCode::OK,
    )
    .await;
    let delivery = &direct["deliveries"][0];
    let base = format!(
        "/v1/namespaces/demo/deliveries/{}",
        delivery["deliveryId"].as_str().unwrap()
    );
    let body = json!({"leaseToken": delivery["lease"]["token"]});
    let before = delivery_snapshot(&db);
    for other in [&b, &jwt_b] {
        for op in ["complete", "renew", "abandon", "dead-letter"] {
            assert_api_error(
                oauth2::post(&broker, other, &format!("{base}/{op}"), body.clone()).await,
                StatusCode::CONFLICT,
                "lease_lost",
            )
            .await;
        }
    }
    assert_eq!(delivery_snapshot(&db), before);
    assert_eq!(
        oauth2::post(&broker, &a2, &format!("{base}/renew"), body.clone())
            .await
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        oauth2::post(&broker, &jwt_a, &format!("{base}/complete"), body)
            .await
            .status(),
        StatusCode::NO_CONTENT
    );

    let mut query = queue_query();
    query["waitMs"] = json!(3000);
    let waiting = broker
        .client
        .post(broker.url(DEMO_RECEIVE))
        .bearer_auth(&jwt_a)
        .json(&query);
    let pending = tokio::spawn(async move { waiting.send().await.unwrap() });
    wait_for_permits(&broker.state.consumer_slots, 7).await;
    assert_eq!(
        broker.post(DEMO_PUBLISH, valid_publish()).await.status(),
        StatusCode::CREATED
    );
    let polled = ok_json(
        timeout(TEST_TIMEOUT, pending).await.unwrap().unwrap(),
        StatusCode::OK,
    )
    .await;
    let delivery = &polled["deliveries"][0];
    let base = format!(
        "/v1/namespaces/demo/deliveries/{}",
        delivery["deliveryId"].as_str().unwrap()
    );
    let body = json!({"leaseToken": delivery["lease"]["token"]});
    assert_api_error(
        oauth2::post(&broker, &b, &format!("{base}/complete"), body.clone()).await,
        StatusCode::CONFLICT,
        "lease_lost",
    )
    .await;
    assert_eq!(
        oauth2::post(&broker, &a1, &format!("{base}/complete"), body)
            .await
            .status(),
        StatusCode::NO_CONTENT
    );
    let connection = rusqlite::Connection::open(&db).unwrap();
    let completed: i64 = connection.query_row("SELECT count(*) FROM deliveries WHERE state = 'completed' AND lease_owner_application IS NULL", [], |row| row.get(0)).unwrap();
    assert_eq!(completed, 2);
    broker.stop().await;
    server.shutdown().await;
}

#[tokio::test]
async fn broker_api_rate_limits_logical_applications_and_invalid_credentials() {
    use std::{sync::OnceLock, time::Instant};

    use super::super::RateLimits;

    fn fixed_time() -> Instant {
        static TIME: OnceLock<Instant> = OnceLock::new();
        *TIME.get_or_init(Instant::now)
    }

    let dir = tempfile::tempdir().unwrap();
    let server = oauth2::jwks_server(Arc::new(AtomicBool::new(false))).await;
    let broker = HttpBroker::start_with_policy(
        &dir.path().join("spool.db"),
        Some(oauth2::verifier(&server).await),
        authorization_policy(OPERATIONAL_POLICY),
        |state| {
            state.limits = Arc::new(RateLimits::with_limits(
                &state.authorization,
                (1, 14),
                (1, 1),
                fixed_time,
            ))
        },
    )
    .await;
    broker.namespace("demo").await;
    broker.queue("demo", "jobs").await;
    let a1 = issue(&broker, "export-worker").await;
    let a2 = issue(&broker, "export-worker").await;
    let b = issue(&broker, "api-client").await;
    let jwt_a = oauth2::token("service-account", "rate-limit");
    assert_eq!(
        oauth2::post(&broker, &a1, DEMO_PUBLISH, valid_publish())
            .await
            .status(),
        StatusCode::CREATED
    );
    for same in [&a2, &jwt_a] {
        let response = oauth2::post(&broker, same, DEMO_PUBLISH, valid_publish()).await;
        assert_eq!(response.headers()[header::RETRY_AFTER], "1");
        assert_api_error(response, StatusCode::TOO_MANY_REQUESTS, "rate_limited").await;
    }
    assert_eq!(
        oauth2::post(&broker, &b, DEMO_PUBLISH, valid_publish())
            .await
            .status(),
        StatusCode::CREATED
    );
    for _ in 0..5 {
        assert_api_error(
            oauth2::post(&broker, "invalid", DEMO_PUBLISH, valid_publish()).await,
            StatusCode::UNAUTHORIZED,
            "unauthorized",
        )
        .await;
    }
    let response = broker.post(DEMO_PUBLISH, valid_publish()).await;
    assert_eq!(response.headers()[header::RETRY_AFTER], "1");
    assert_api_error(response, StatusCode::TOO_MANY_REQUESTS, "rate_limited").await;
    broker.stop().await;
    server.shutdown().await;
}

#[tokio::test]
async fn broker_api_bounds_inflight_requests_and_body_extraction() {
    use super::super::BodyTimeout;

    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("spool.db");
    let broker = HttpBroker::start_with_policy(
        &db,
        None,
        authorization_policy(OPERATIONAL_POLICY),
        |state| state.body_timeout = BodyTimeout(Duration::from_millis(200)),
    )
    .await;
    broker.namespace("demo").await;
    broker.queue("demo", "jobs").await;
    let a = issue(&broker, "export-worker").await;
    let b = issue(&broker, "api-client").await;
    let mut query = queue_query();
    query["waitMs"] = json!(30_000);
    let mut pending = Vec::new();
    for i in 1..=2 {
        let request = broker
            .client
            .post(broker.url(DEMO_RECEIVE))
            .bearer_auth(&a)
            .json(&query);
        pending.push(tokio::spawn(async move { request.send().await }));
        wait_for_permits(&broker.state.consumer_slots, 8 - i).await;
    }
    let response = oauth2::post(&broker, &a, DEMO_RECEIVE, queue_query()).await;
    assert!(response.headers().get(header::RETRY_AFTER).is_none());
    assert_api_error(
        response,
        StatusCode::TOO_MANY_REQUESTS,
        "consumer_capacity_exhausted",
    )
    .await;
    assert_eq!(
        oauth2::post(&broker, &b, DEMO_RECEIVE, queue_query())
            .await
            .status(),
        StatusCode::OK
    );
    for handle in pending {
        handle.abort();
        let _ = handle.await;
    }
    wait_for_permits(&broker.state.consumer_slots, 8).await;
    wait_for_permits(&broker.state.request_slots, 64).await;

    let slots = broker
        .state
        .request_slots
        .clone()
        .try_acquire_many_owned(64)
        .unwrap();
    assert_api_error(
        broker.post(DEMO_PUBLISH, valid_publish()).await,
        StatusCode::TOO_MANY_REQUESTS,
        "request_capacity_exhausted",
    )
    .await;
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
    drop(slots);

    let mut stream = TcpStream::connect(broker.server.endpoint.socket_addrs(|| None).unwrap()[0])
        .await
        .unwrap();
    let header = format!(
        "POST {DEMO_PUBLISH} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {TEST_TOKEN}\r\nContent-Type: application/json\r\nContent-Length: 100\r\nConnection: close\r\n\r\n{{"
    );
    stream.write_all(header.as_bytes()).await.unwrap();
    let mut response = String::new();
    timeout(TEST_TIMEOUT, stream.read_to_string(&mut response))
        .await
        .unwrap()
        .unwrap();
    assert!(response.starts_with("HTTP/1.1 408 "), "{response}");
    assert!(response.contains("cache-control: no-store"));
    assert!(response.contains("\"code\":\"request_body_timeout\""));
    wait_for_permits(&broker.state.request_slots, 64).await;
    assert_eq!(delivery_snapshot(&db), (0, vec![]));
    broker.stop().await;
}

#[tokio::test]
async fn broker_api_bounds_bearer_tokens_and_strips_credentials_before_dispatch() {
    use axum::{Extension, Router, http::HeaderMap, middleware, routing::get};

    use super::super::{BrokerApiState, Principal, RequestPolicy, protect_request};

    let state = BrokerApiState::new(
        MessageStoreHandle::stopped_for_test(),
        CancellationToken::new(),
        super::super::AuthorizationPolicy::default(),
    );
    let policy = RequestPolicy {
        token: test_token(),
        store: state.store.clone(),
        authentication_slots: state.authentication_slots.clone(),
        request_slots: state.request_slots.clone(),
        limits: state.limits.clone(),
        body_timeout: state.body_timeout,
        shutdown: state.shutdown.clone(),
        oauth2: None,
        active: None,
        authorization: state.authorization.clone(),
    };
    let server = TestServer::start(
        Router::new()
            .route(
                "/protected",
                get(
                    |Extension(principal): Extension<Principal>, headers: HeaderMap| async move {
                        assert!(matches!(principal, Principal::Bootstrap));
                        assert!(!headers.contains_key(header::AUTHORIZATION));
                        StatusCode::NO_CONTENT
                    },
                ),
            )
            .route_layer(middleware::from_fn_with_state(policy, protect_request)),
    )
    .await;
    let client = Client::builder()
        .no_proxy()
        .timeout(TEST_TIMEOUT)
        .build()
        .unwrap();
    let url = server.endpoint.join("/protected").unwrap();
    let accepted = client
        .get(url.clone())
        .bearer_auth(TEST_TOKEN)
        .send()
        .await
        .unwrap();
    assert_eq!(accepted.status(), StatusCode::NO_CONTENT);
    assert_eq!(accepted.headers()[header::CACHE_CONTROL], "no-store");

    // With only 16 KiB, this structure would take the OAuth2 challenge path.
    let oversized = format!("{}.claim.signature", "A".repeat(16 * 1024));
    let rejected = client.get(url).bearer_auth(oversized).send().await.unwrap();
    assert_api_error(rejected, StatusCode::UNAUTHORIZED, "unauthorized").await;
    server.shutdown().await;
}

#[tokio::test]
async fn broker_api_enforces_batch_complete_authorization() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("spool.db");
    let server = oauth2::jwks_server(Arc::new(AtomicBool::new(false))).await;
    let policy = authorization_policy(
        r#"
        [[applications]]
        namespace = "demo"
        application = "export-worker"
        consume = ["queue:jobs"]
        [[applications]]
        namespace = "demo"
        application = "peer"
        consume = ["queue:jobs"]
    "#,
    );
    let broker =
        HttpBroker::start_with_policy(&db, Some(oauth2::verifier(&server).await), policy, |_| {})
            .await;
    broker.namespace("demo").await;
    broker.namespace("other").await;
    for name in ["jobs", "billing"] {
        broker.queue("demo", name).await;
        let mut input = valid_publish();
        input["target"] = json!({"kind":"queue","name":name});
        input.as_object_mut().unwrap().remove("deduplicationKey");
        assert_eq!(
            broker
                .post("/v1/namespaces/demo/publish", input)
                .await
                .status(),
            StatusCode::CREATED
        );
    }
    let consumer = issue(&broker, "export-worker").await;
    let peer = issue(&broker, "peer").await;
    let unconfigured = issue(&broker, "unconfigured").await;
    let token = oauth2::token("service-account", "batch-complete");
    let receive = "/v1/namespaces/demo/receive";
    let jobs = ok_json(
        oauth2::post(
            &broker,
            &consumer,
            receive,
            json!({"target":{"kind":"queue","name":"jobs"},"limit":1}),
        )
        .await,
        StatusCode::OK,
    )
    .await;
    let billing = ok_json(
        broker
            .post(
                receive,
                json!({"target":{"kind":"queue","name":"billing"},"limit":1}),
            )
            .await,
        StatusCode::OK,
    )
    .await;
    let entry = |body: &Value| {
        json!({
            "deliveryId": body["deliveries"][0]["deliveryId"],
            "leaseToken": body["deliveries"][0]["lease"]["token"]
        })
    };
    let allowed = entry(&jobs);
    let denied = entry(&billing);
    {
        // A persisted lease can predate a narrower authorization policy.
        let db = rusqlite::Connection::open(&db).unwrap();
        let id = denied["deliveryId"]
            .as_str()
            .unwrap()
            .parse::<i64>()
            .unwrap();
        db.execute(
            "UPDATE deliveries SET lease_owner_application='export-worker' WHERE id=?1",
            [id],
        )
        .unwrap();
    }
    let route = "/v1/namespaces/demo/deliveries/complete-batch";
    let snapshot = delivery_snapshot(&db);
    for (auth, path, status) in [
        (&unconfigured, route, StatusCode::FORBIDDEN),
        (
            &consumer,
            "/v1/namespaces/other/deliveries/complete-batch",
            StatusCode::FORBIDDEN,
        ),
    ] {
        assert_eq!(
            oauth2::post(&broker, auth, path, json!({"settlements":[allowed]}))
                .await
                .status(),
            status
        );
    }
    for entries in [
        vec![],
        vec![allowed.clone(), allowed.clone()],
        vec![allowed.clone(); 17],
        vec![
            allowed.clone(),
            json!({"deliveryId":"99","leaseToken":"invalid"}),
        ],
    ] {
        assert_eq!(
            oauth2::post(&broker, &consumer, route, json!({"settlements":entries}))
                .await
                .status(),
            StatusCode::BAD_REQUEST
        );
    }
    let response = ok_json(
        oauth2::post(&broker, &peer, route, json!({"settlements":[allowed]})).await,
        StatusCode::OK,
    )
    .await;
    assert_eq!(
        response["results"],
        json!([{"deliveryId":allowed["deliveryId"],"status":"lease_lost"}])
    );
    assert_eq!(delivery_snapshot(&db), snapshot);

    let response = ok_json(
        oauth2::post(
            &broker,
            &token,
            route,
            json!({"settlements":[denied,allowed]}),
        )
        .await,
        StatusCode::OK,
    )
    .await;
    assert_eq!(
        response["results"],
        json!([
            {"deliveryId":denied["deliveryId"],"status":"lease_lost"},
            {"deliveryId":allowed["deliveryId"],"status":"completed"}
        ])
    );
    let after = delivery_snapshot(&db);
    assert_eq!(after.0, snapshot.0);
    assert_eq!(after.1[1], snapshot.1[1]);
    broker.stop().await;
    server.shutdown().await;
}
