use super::*;
use crate::broker::access::local::LocalAdmin;
use crate::broker::message::PublishTarget;
use crate::broker::resource::EntityKey;
use crate::broker::store::actor::start_local_message_store;

const KEYS: &str = "/admin/api/v1/keys";
const CONFIG: &str = "/admin/api/v1/configuration";

#[tokio::test]
async fn privileged_admin_operations_apply_the_configured_console_policy() {
    for local_login in [true, false] {
        for mode in [
            PrivilegedAuthentication::StepUp,
            PrivilegedAuthentication::Session,
        ] {
            check_policy(local_login, mode).await;
        }
    }
}

async fn check_policy(local_login: bool, mode: PrivilegedAuthentication) {
    let dir = tempfile::tempdir().unwrap();
    let database = dir.path().join("broker.db");
    let (store, worker) = if local_login {
        start_local_message_store(database.clone()).await
    } else {
        start_message_store(database.clone()).await
    }
    .unwrap();
    let ns = "demo".parse().unwrap();
    for namespace in ["demo", "private"] {
        store
            .create_namespace(namespace.parse().unwrap())
            .await
            .unwrap();
    }
    store
        .create_entity(EntityKey::new(
            ns,
            PublishTarget::Queue("jobs".parse().unwrap()),
        ))
        .await
        .unwrap();
    let auth = if local_login {
        Arc::new(AccessConfig::local(dir.path().join("control.sock"), 20_001).unwrap())
    } else {
        federated_config(dir.path())
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let origin = reqwest::Url::parse(&format!("http://{address}")).unwrap();
    let mut settings = match auth.management.as_ref() {
        Some(config) => Settings::for_target(&config.origin, &config.oidc),
        None => Settings::for_local(),
    }
    .unwrap();
    settings.origin = origin;
    settings.privileged_auth = mode;
    let policy = Access::start(store.clone(), auth).await.unwrap();
    let mut grant = r#"version = 1
[[applications]]
namespace = "demo"
application = "worker"
publish = ["queue:jobs"]
"#
    .to_owned();
    if !local_login {
        grant.push_str(
            r#"
[[console_grants]]
issuer = "https://issuer.example/"
subject = "admin"
role = "admin"
scope = "broker"

[[console_grants]]
issuer = "https://issuer.example/"
subject = "namespace-admin"
role = "admin"
scope = "namespace"
namespace = "demo"

[[console_grants]]
issuer = "https://issuer.example/"
subject = "operator"
role = "operator"
scope = "namespace"
namespace = "demo"
"#,
        );
    }
    let revision = policy
        .apply(policy.snapshot().revision, grant, "test".into())
        .await
        .unwrap();
    let (local, generation) = if local_login {
        let local = LocalAdmin::load(&store).await.unwrap();
        let code = local.issue_code(false).unwrap();
        let generation = local
            .save(&store, code, "test-password-not-for-use".into())
            .await
            .unwrap();
        (Some(local), Some(generation))
    } else {
        (None, None)
    };
    let configuration =
        Configuration::start_target(Some((0, Document::default())), store.clone(), Vec::new())
            .await
            .unwrap();
    let stop = CancellationToken::new();
    let console = Console::new_target(
        settings,
        store.clone(),
        configuration.clone(),
        policy.clone(),
        local,
        Health::default(),
        stop.clone(),
        Deployment {
            bind_address: address.to_string(),
            database,
            telemetry: Default::default(),
            version: env!("CARGO_PKG_VERSION"),
            amqp_enabled: false,
        },
    )
    .await
    .unwrap();
    let server = TestServer::from_listener(listener, console.clone().router());
    let client = Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let session = async |subject: &str| {
        let cookie = console
            .shared
            .sessions
            .replace_session(
                Identity {
                    issuer: if local_login {
                        super::super::local::ISSUER
                    } else {
                        "https://issuer.example/"
                    }
                    .into(),
                    subject: subject.into(),
                    // A valid browser session with old (local) or absent (OIDC) freshness evidence.
                    authenticated_at: local_login.then_some(1),
                    local_generation: generation,
                },
                false,
                false,
                Some(revision),
                &HeaderMap::new(),
            )
            .unwrap()
            .split(';')
            .next()
            .unwrap()
            .to_owned();
        let auth = json_body(
            call(
                &client,
                &server,
                Method::GET,
                "/admin/api/v1/session",
                Some(&cookie),
                None,
                None,
            )
            .await,
            StatusCode::OK,
        )
        .await;
        (cookie, auth["csrf"].as_str().unwrap().to_owned())
    };
    let (admin, csrf) = session("admin").await;
    let admin_call = async |method, route: &str, body| {
        call(
            &client,
            &server,
            method,
            route,
            Some(&admin),
            Some(&csrf),
            body,
        )
        .await
    };
    let issue = json!({"namespace":"demo", "application":"worker"});
    for (cookie, token, expected) in [
        (None, None, StatusCode::UNAUTHORIZED),
        (Some(admin.as_str()), Some("wrong"), StatusCode::FORBIDDEN),
    ] {
        let response = call(
            &client,
            &server,
            Method::POST,
            KEYS,
            cookie,
            token,
            Some(issue.clone()),
        )
        .await;
        assert_eq!(response.status(), expected);
    }
    let response = client
        .post(server.endpoint.join(KEYS).unwrap())
        .header(header::ORIGIN, "https://other.invalid")
        .header(header::COOKIE, &admin)
        .header("x-csrf-token", &csrf)
        .json(&issue)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);

    let outcome = admin_call(Method::POST, KEYS, Some(issue.clone())).await;
    if mode == PrivilegedAuthentication::StepUp {
        assert_eq!(
            json_body(outcome, StatusCode::FORBIDDEN).await["code"],
            "reauthentication_required"
        );
    } else {
        let key = json_body(outcome, StatusCode::OK).await;
        let key_id = key["keyId"].as_str().unwrap();
        let revoke = format!("{KEYS}/{key_id}/revoke?namespace=demo");
        assert_eq!(
            admin_call(Method::POST, &revoke, None).await.status(),
            StatusCode::NO_CONTENT
        );

        let before = json_body(admin_call(Method::GET, CONFIG, None).await,
            StatusCode::OK).await["configuration"].clone();
        let mut next = before.clone();
        next["document"]["historyTargets"] = json!([{"namespace":"demo","target":"queue:jobs"}]);
        let updated = json_body(
            admin_call(Method::PUT, CONFIG, Some(next.clone())).await,
            StatusCode::OK,
        )
        .await;
        next["revision"] = updated["revision"].clone();
        next["document"]["historyTargets"] = json!([]);
        let updated_again = json_body(
            admin_call(Method::PUT, CONFIG, Some(next)).await,
            StatusCode::OK,
        )
        .await;
        let restore = format!(
            "{CONFIG}/revisions/{}/restore",
            updated["revision"].as_i64().unwrap()
        );
        let restored = json_body(
            admin_call(
                Method::POST,
                &restore,
                Some(json!({"revision":updated_again["revision"]})),
            )
            .await,
            StatusCode::OK,
        )
        .await;
        assert_eq!(restored["document"], updated["document"]);
        let audit = json_body(
            admin_call(Method::GET, "/admin/api/v1/audit", None).await,
            StatusCode::OK,
        )
        .await;
        for action in [
            "key.issue",
            "key.revoke",
            "configuration.apply",
            "configuration.restore",
        ] {
            assert!(
                audit["items"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|entry| entry["action"] == action)
            );
        }

        if !local_login {
            for (subject, method, route, body, expected) in [
                (
                    "operator",
                    Method::POST,
                    KEYS,
                    issue.clone(),
                    StatusCode::FORBIDDEN,
                ),
                (
                    "namespace-admin",
                    Method::POST,
                    KEYS,
                    json!({"namespace":"private","application":"worker"}),
                    StatusCode::FORBIDDEN,
                ),
                (
                    "namespace-admin",
                    Method::PUT,
                    CONFIG,
                    before,
                    StatusCode::FORBIDDEN,
                ),
                (
                    "namespace-admin",
                    Method::POST,
                    KEYS,
                    issue.clone(),
                    StatusCode::OK,
                ),
            ] {
                let (cookie, token) = session(subject).await;
                let response = call(
                    &client,
                    &server,
                    method,
                    route,
                    Some(&cookie),
                    Some(&token),
                    Some(body),
                )
                .await;
                assert_eq!(response.status(), expected, "{subject} on {route}");
            }
        }
        let logout = admin_call(Method::POST, "/admin/api/v1/session/logout", None).await;
        assert_eq!(logout.status(), StatusCode::NO_CONTENT);
        let after = admin_call(Method::POST, KEYS, Some(issue)).await;
        assert_eq!(after.status(), StatusCode::UNAUTHORIZED);
    }

    stop.cancel();
    server.shutdown().await;
    drop(console);
    drop(configuration);
    drop(policy);
    drop(store);
    worker.join().await.unwrap();
}
