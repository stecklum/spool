use axum::body::Body;
use reqwest::Url;
use rusqlite::Connection;
use serde_json::{Value, json};
use tower::ServiceExt;

use crate::{
    broker::{
        access::AccessConfig,
        security::oauth2::tests::{AUDIENCE, ISSUER, JWKS, claims, sign, unix_now},
        store::actor::start_message_store,
    },
    test_support::TestServer,
};

use super::*;

const MANAGEMENT_AUDIENCE: &str = "spool-ops";
const PUBLISH: &str = "/v1/namespaces/demo/publish";
const MANAGE_QUEUES: &str = "/v1/namespaces/demo/queues";

const POLICY: &str = r#"
version = 1

[[applications]]
namespace = "demo"
application = "worker"
publish = ["queue:jobs"]

[[data_oauth_bindings]]
issuer = "https://issuer.example.test"
subject = "worker-account"
client_id = "worker-client"
namespace = "demo"
application = "worker"

[[management_oauth_bindings]]
issuer = "https://issuer.example.test"
subject = "provisioner-account"
client_id = "provisioner-client"
namespace = "demo"
permissions = ["queue:create"]
"#;

fn config(directory: &tempfile::TempDir, jwks_url: &Url) -> Arc<AccessConfig> {
    let path = directory.path().join("auth.toml");
    let socket = directory.path().join("control.sock");
    std::fs::write(
        &path,
        format!(
            r#"
version = 1

[data.api_keys]
enabled = false
max_ttl = "2160h"

[data.oauth2]
issuer = "{ISSUER}"
jwks_url = "{ISSUER}/keys"
audience = "{AUDIENCE}"
max_token_ttl = "15m"

[management]
bind_addr = "127.0.0.1:3001"
origin = "https://ops.example.test"

[management.oidc]
issuer = "{ISSUER}"
client_id = "console-client"
client_secret_file = "/run/secrets/console"
idle_timeout = "30m"
absolute_timeout = "8h"
privileged_max_auth_age = "5m"
privileged_acr = "urn:example:webauthn"

[management.oauth2]
issuer = "{ISSUER}"
jwks_url = "{ISSUER}/keys"
audience = "{MANAGEMENT_AUDIENCE}"
max_token_ttl = "5m"

[control]
socket = "{socket}"
allowed_uids = [1]
"#,
            socket = socket.display()
        ),
    )
    .unwrap();
    // Deployment trust requires HTTPS. The in-process HTTP fixture injects its URL
    // after loading the configuration so only the tests bypass that constraint.
    let mut config = AccessConfig::load(&path).unwrap();
    config.data.oauth2.as_mut().unwrap().jwks_url = jwks_url.clone();
    config.management.as_mut().unwrap().oauth2.jwks_url = jwks_url.clone();
    Arc::new(config)
}

fn token(subject: &str, client_id: &str, audience: &str) -> String {
    let now = unix_now();
    let mut token_claims = claims(subject, client_id, now - 1, now + 240);
    token_claims["aud"] = json!(audience);
    sign("key-a", &token_claims)
}

async fn post(router: &Router, path: &str, bearer: &str, body: Value) -> StatusCode {
    let request = axum::http::Request::builder()
        .method("POST")
        .uri(path)
        .header(AUTHORIZATION, format!("Bearer {bearer}"))
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    router.clone().oneshot(request).await.unwrap().status()
}

fn publish_body() -> Value {
    json!({
        "target": {"kind": "queue", "name": "jobs"},
        "subject": "jobs.requested",
        "contentType": "application/octet-stream",
        "payloadBase64": "AA=="
    })
}

#[tokio::test]
async fn federated_auth_separates_audiences_scopes_and_blocks_signing_keys() {
    let jwks = TestServer::start(Router::new().route("/deliver", get(|| async { JWKS }))).await;
    let directory = tempfile::tempdir().unwrap();
    let db = directory.path().join("spool.db");
    let (store, worker) = start_message_store(db.clone()).await.unwrap();
    let demo = "demo".parse::<EntityName>().unwrap();
    store.create_namespace(demo.clone()).await.unwrap();
    store
        .create_namespace("other".parse().unwrap())
        .await
        .unwrap();
    store
        .create_entity(EntityKey::new(
            demo,
            PublishTarget::Queue("jobs".parse().unwrap()),
        ))
        .await
        .unwrap();

    let config = config(&directory, &jwks.endpoint);
    let access = Access::start(store.clone(), config.clone()).await.unwrap();
    let revision = access
        .apply(0, POLICY.into(), "test:operator".into())
        .await
        .unwrap();
    let shutdown = CancellationToken::new();
    let data_router = data(
        store.clone(),
        DataAccess::new(access.clone(), &config.data).unwrap(),
        Health::default(),
        shutdown.clone(),
    );
    let management_router = management(
        store.clone(),
        access.clone(),
        &config.management.as_ref().unwrap().oauth2,
        Health::default(),
        shutdown,
    )
    .unwrap();
    let workload = token("worker-account", "worker-client", AUDIENCE);
    let provisioner = token(
        "provisioner-account",
        "provisioner-client",
        MANAGEMENT_AUDIENCE,
    );
    let queue = json!({"name": "provisioned"});
    assert_eq!(
        post(&data_router, PUBLISH, &workload, publish_body()).await,
        StatusCode::CREATED
    );
    assert_eq!(
        post(&data_router, PUBLISH, &provisioner, publish_body()).await,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        post(&management_router, MANAGE_QUEUES, &workload, queue.clone()).await,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        post(
            &management_router,
            "/v1/namespaces/other/queues",
            &provisioner,
            queue.clone(),
        )
        .await,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        post(
            &management_router,
            "/v1/namespaces/demo/topics",
            &provisioner,
            queue.clone(),
        )
        .await,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        post(&management_router, MANAGE_QUEUES, &provisioner, queue).await,
        StatusCode::CREATED
    );

    let db = Connection::open(db).unwrap();
    let entry: (String, String) = db
        .query_row(
            "SELECT actor, target FROM admin_audit WHERE action = 'queue.create'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(
        entry,
        (
            format!("oauth2:{ISSUER} · provisioner-account · provisioner-client"),
            "demo/queue:provisioned".into()
        )
    );

    access
        .apply(
            revision,
            format!("{POLICY}\n[[blocked_jwks_keys]]\nissuer = \"{ISSUER}\"\nkey_id = \"key-a\"\n"),
            "test:operator".into(),
        )
        .await
        .unwrap();
    assert_eq!(
        post(&data_router, PUBLISH, &workload, publish_body()).await,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        post(
            &management_router,
            MANAGE_QUEUES,
            &provisioner,
            json!({"name": "blocked"}),
        )
        .await,
        StatusCode::UNAUTHORIZED
    );

    drop(db);
    drop(management_router);
    drop(data_router);
    drop(access);
    drop(store);
    worker.join().await.unwrap();
    jwks.shutdown().await;
}
