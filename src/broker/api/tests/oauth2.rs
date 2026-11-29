use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use axum::{Router, routing::get};

use crate::broker::{
    runtime::run_broker_on,
    security::oauth2::{
        OAuth2Config, OAuth2Error, OAuth2Verifier,
        tests::{CONFIG, JWKS, claims, sign, unix_now},
    },
};
use crate::config::BrokerConfig;

use super::*;

pub(super) async fn jwks_server(unavailable: Arc<AtomicBool>) -> TestServer {
    TestServer::start(Router::new().route(
        "/deliver",
        get(move || {
            let status = if unavailable.load(Ordering::SeqCst) {
                StatusCode::SERVICE_UNAVAILABLE
            } else {
                StatusCode::OK
            };
            async move { (status, JWKS) }
        }),
    ))
    .await
}

pub(super) async fn verifier(server: &TestServer) -> Arc<OAuth2Verifier> {
    let config = OAuth2Config::for_loopback_test(CONFIG, server.endpoint.clone());
    Arc::new(OAuth2Verifier::load(config).await.unwrap())
}

pub(super) fn token(subject: &str, jti: &str) -> String {
    let now = unix_now();
    let mut claims = claims(subject, "worker", now - 5, now + 300);
    claims["jti"] = json!(jti);
    sign("key-a", &claims)
}

pub(super) async fn post(broker: &HttpBroker, token: &str, route: &str, body: Value) -> Response {
    broker
        .client
        .post(broker.url(route))
        .bearer_auth(token)
        .json(&body)
        .send()
        .await
        .unwrap()
}

async fn assert_invalid_token(response: Response) {
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
    assert_eq!(
        response.headers()[header::WWW_AUTHENTICATE],
        "Bearer error=\"invalid_token\""
    );
    assert_eq!(
        response.json::<Value>().await.unwrap(),
        json!({"code":"unauthorized", "message":"A valid Bearer token is required."})
    );
}

async fn register_resources(broker: &HttpBroker) {
    for namespace in ["demo", "other"] {
        broker.namespace(namespace).await;
        broker.queue(namespace, "jobs").await;
    }
}

#[tokio::test]
async fn broker_api_authenticates_oauth2_without_weakening_access_control() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("spool.db");
    let server = jwks_server(Arc::new(AtomicBool::new(false))).await;
    let broker = HttpBroker::start_with_oauth2(&db, Some(verifier(&server).await)).await;
    register_resources(&broker).await;
    let issued = ok_json(
        broker
            .post(
                "/v1/namespaces/demo/api-keys",
                json!({"application":"api-client"}),
            )
            .await,
        StatusCode::CREATED,
    )
    .await;
    assert_eq!(
        post(
            &broker,
            issued["apiKey"].as_str().unwrap(),
            DEMO_PUBLISH,
            valid_publish()
        )
        .await
        .status(),
        StatusCode::CREATED
    );

    let now = unix_now();
    let mut privileged_claims = claims("service-account", "worker", now - 5, now + 300);
    privileged_claims["namespace"] = json!("other");
    privileged_claims["roles"] = json!(["administrator"]);
    privileged_claims["groups"] = json!(["operators"]);
    privileged_claims["scope"] = json!("admin");
    let signed = sign("key-a", &privileged_claims);
    assert_eq!(
        post(&broker, &signed, DEMO_PUBLISH, valid_publish())
            .await
            .status(),
        StatusCode::CREATED
    );
    for (route, body) in [
        ("/v1/namespaces/other/publish", valid_publish()),
        ("/v1/namespaces/absent/publish", valid_publish()),
        ("/v1/namespaces/demo/queues", json!({"name":"denied"})),
        ("/v1/namespaces", json!({"name":"denied"})),
        (
            "/v1/namespaces/demo/api-keys",
            json!({"application":"denied"}),
        ),
        (DEMO_DLQ, queue_query()),
    ] {
        assert_api_error(
            post(&broker, &signed, route, body).await,
            StatusCode::FORBIDDEN,
            "forbidden",
        )
        .await;
    }
    let unmapped = sign(
        "key-a",
        &claims("service-account", "other-client", now - 5, now + 300),
    );
    assert_api_error(
        post(&broker, &unmapped, DEMO_PUBLISH, valid_publish()).await,
        StatusCode::FORBIDDEN,
        "forbidden",
    )
    .await;
    let expired = sign(
        "key-a",
        &claims("service-account", "worker", now - 10, now - 1),
    );
    for invalid in ["not.a.jwt", &expired] {
        assert_invalid_token(post(&broker, invalid, DEMO_PUBLISH, valid_publish()).await).await;
    }
    let connection = rusqlite::Connection::open(&db).unwrap();
    let counts: (i64, i64, i64, i64, i64) = connection.query_row(
        "SELECT (SELECT count(*) FROM namespaces), (SELECT count(*) FROM queues),
            (SELECT count(*) FROM api_keys), (SELECT count(*) FROM messages WHERE namespace = 'demo'),
            (SELECT count(*) FROM messages WHERE namespace <> 'demo')",
        [], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?)),
    ).unwrap();
    assert_eq!(counts, (2, 2, 1, 2, 0));
    drop(connection);
    broker.stop().await;

    let disabled = HttpBroker::start(&db).await;
    assert_invalid_token(post(&disabled, &signed, DEMO_PUBLISH, valid_publish()).await).await;
    disabled.stop().await;
    server.shutdown().await;
}

#[tokio::test]
async fn broker_api_supports_oauth2_publish_receive_and_settlement() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("spool.db");
    let server = jwks_server(Arc::new(AtomicBool::new(false))).await;
    let broker = HttpBroker::start_with_oauth2(&db, Some(verifier(&server).await)).await;
    register_resources(&broker).await;
    let original = token("service-account", "initial");
    let published = ok_json(
        post(&broker, &original, DEMO_PUBLISH, valid_publish()).await,
        StatusCode::CREATED,
    )
    .await;
    let batch = ok_json(
        post(&broker, &original, DEMO_RECEIVE, queue_query()).await,
        StatusCode::OK,
    )
    .await;
    let delivery = &batch["deliveries"][0];
    assert_eq!(delivery["message"]["messageId"], published["messageId"]);
    let delivery_id = delivery["deliveryId"].as_str().unwrap();
    let lease = json!({"leaseToken": delivery["lease"]["token"]});
    let renewed = ok_json(
        post(
            &broker,
            &original,
            &settlement_path("demo", delivery_id, "renew"),
            lease.clone(),
        )
        .await,
        StatusCode::OK,
    )
    .await;
    assert_eq!(renewed["token"], delivery["lease"]["token"]);
    let complete = settlement_path("demo", delivery_id, "complete");
    let foreign = token("other-account", "foreign");
    assert_api_error(
        post(&broker, &foreign, &complete, lease.clone()).await,
        StatusCode::FORBIDDEN,
        "forbidden",
    )
    .await;
    let renewed_token = token("service-account", "replacement");
    assert_eq!(
        post(&broker, &renewed_token, &complete, lease)
            .await
            .status(),
        StatusCode::NO_CONTENT
    );
    let connection = rusqlite::Connection::open(&db).unwrap();
    let status: String = connection
        .query_row(
            "SELECT state FROM deliveries WHERE id=?1",
            [delivery_id.parse::<i64>().unwrap()],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(status, "completed");
    drop(connection);

    let now = unix_now();
    let expires = now + 3;
    let short_lived = sign(
        "key-a",
        &claims("service-account", "worker", now - 5, expires),
    );
    let mut query = queue_query();
    query["waitMs"] = json!(8_000);
    let request = broker
        .client
        .post(broker.url(DEMO_RECEIVE))
        .bearer_auth(&short_lived)
        .json(&query);
    let capacity = broker.state.consumer_slots.available_permits();
    let waiting = tokio::spawn(async move { request.send().await.unwrap() });
    wait_for_permits(&broker.state.consumer_slots, capacity - 1).await;
    assert_eq!(broker.state.authentication_slots.available_permits(), 16);
    timeout(Duration::from_secs(5), async {
        while unix_now() < expires {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_invalid_token(post(&broker, &short_lived, DEMO_RECEIVE, queue_query()).await).await;
    let published = ok_json(
        post(&broker, &renewed_token, DEMO_PUBLISH, valid_publish()).await,
        StatusCode::CREATED,
    )
    .await;
    let received = ok_json(
        timeout(TEST_TIMEOUT, waiting).await.unwrap().unwrap(),
        StatusCode::OK,
    )
    .await;
    assert_eq!(
        received["deliveries"][0]["message"]["messageId"],
        published["messageId"]
    );
    wait_for_permits(&broker.state.consumer_slots, capacity).await;
    broker.stop().await;
    server.shutdown().await;
}

#[tokio::test]
async fn broker_runtime_initializes_oauth2_and_preserves_fail_closed_behavior() {
    use tokio::net::TcpListener;

    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("spool.db");
    let unavailable = Arc::new(AtomicBool::new(false));
    let server = jwks_server(unavailable.clone()).await;
    let client = Client::builder()
        .no_proxy()
        .timeout(TEST_TIMEOUT)
        .build()
        .unwrap();
    let launch = |oauth2: Option<OAuth2Config>| {
        let path = db.clone();
        let authorization = oauth2
            .as_ref()
            .map(|_| super::authorization_policy(super::OPERATIONAL_POLICY));
        async move {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let bind_addr = listener.local_addr().unwrap();
            let shutdown = CancellationToken::new();
            let broker = tokio::spawn(run_broker_on(
                listener,
                BrokerConfig {
                    allow_remote_bind: false,
                    monitoring: None,
                    bind_addr,
                    database_path: path,
                    api_token: test_token(),
                    webhook: None,
                    oauth2,
                    authorization,
                },
                shutdown.clone(),
            ));
            (bind_addr, shutdown, broker)
        }
    };
    let assert_database_released = || {
        let connection = rusqlite::Connection::open(&db).unwrap();
        let mode: String = connection
            .pragma_update_and_check(None, "journal_mode", "DELETE", |row| row.get(0))
            .unwrap();
        assert_eq!(mode, "delete");
    };

    let (addr, shutdown, runtime) = launch(None).await;
    for namespace in ["demo", "other"] {
        let response = client
            .post(format!("http://{addr}/v1/namespaces"))
            .bearer_auth(TEST_TOKEN)
            .json(&json!({"name":namespace}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CREATED);
    }
    shutdown.cancel();
    timeout(TEST_TIMEOUT, runtime)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_database_released();

    let config = OAuth2Config::for_loopback_test(CONFIG, server.endpoint.clone());
    let (addr, shutdown, runtime) = launch(Some(config)).await;
    let response = client
        .get(format!("http://{addr}/livez"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let signed = token("service-account", "runtime");
    let response = client
        .post(format!("http://{addr}{DEMO_PUBLISH}"))
        .bearer_auth(&signed)
        .json(&valid_publish())
        .send()
        .await
        .unwrap();
    assert_api_error(response, StatusCode::NOT_FOUND, "target_not_found").await;
    shutdown.cancel();
    timeout(TEST_TIMEOUT, runtime)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_database_released();

    let unknown = CONFIG.replace("namespace = \"demo\"", "namespace = \"missing\"");
    let config = OAuth2Config::for_loopback_test(&unknown, server.endpoint.clone());
    let (addr, _, runtime) = launch(Some(config)).await;
    let error = timeout(TEST_TIMEOUT, runtime)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert!(matches!(
        error.downcast_ref::<crate::broker::store::StoreError>(),
        Some(crate::broker::store::StoreError::NamespaceNotFound)
    ));
    assert!(tokio::net::TcpStream::connect(addr).await.is_err());
    assert_database_released();

    let offline_server = jwks_server(Arc::new(AtomicBool::new(false))).await;
    let config = OAuth2Config::for_loopback_test(CONFIG, offline_server.endpoint.clone());
    offline_server.shutdown().await;
    let (addr, _, runtime) = launch(Some(config)).await;
    let error = timeout(TEST_TIMEOUT, runtime)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert_eq!(
        error.downcast_ref::<OAuth2Error>(),
        Some(&OAuth2Error::KeysUnavailable)
    );
    assert!(tokio::net::TcpStream::connect(addr).await.is_err());
    assert_database_released();

    let verifier = verifier(&server).await;
    let broker = HttpBroker::start_with_oauth2(&db, Some(verifier.clone())).await;
    broker.queue("demo", "jobs").await;
    let issued = ok_json(
        broker
            .post(
                "/v1/namespaces/demo/api-keys",
                json!({"application":"api-client"}),
            )
            .await,
        StatusCode::CREATED,
    )
    .await;
    let api_key = issued["apiKey"].as_str().unwrap();
    let permits = broker
        .state
        .authentication_slots
        .clone()
        .try_acquire_many_owned(16)
        .unwrap();
    for credential in [&signed, api_key] {
        assert_api_error(
            post(&broker, credential, DEMO_PUBLISH, valid_publish()).await,
            StatusCode::TOO_MANY_REQUESTS,
            "authentication_capacity_exhausted",
        )
        .await;
    }
    let bootstrap = broker
        .request(Method::GET, "/v1/namespaces/demo")
        .send()
        .await
        .unwrap();
    assert_eq!(bootstrap.status(), StatusCode::OK);
    drop(permits);
    assert_eq!(
        post(&broker, &signed, DEMO_PUBLISH, valid_publish())
            .await
            .status(),
        StatusCode::CREATED
    );
    unavailable.store(true, Ordering::SeqCst);
    verifier.age_keys_for_test(Duration::from_secs(300)).await;
    assert_api_error(
        post(&broker, &signed, DEMO_PUBLISH, valid_publish()).await,
        StatusCode::SERVICE_UNAVAILABLE,
        "identity_provider_unavailable",
    )
    .await;
    assert_eq!(broker.state.authentication_slots.available_permits(), 16);
    assert_eq!(
        post(&broker, api_key, DEMO_PUBLISH, valid_publish())
            .await
            .status(),
        StatusCode::CREATED
    );
    broker.stop().await;
    server.shutdown().await;
}
