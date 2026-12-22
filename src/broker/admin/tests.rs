use super::session::{Identity, Role, Settings};
use super::{Console, authorization::PrivilegedAuthentication};
use crate::broker::access::{Access, AccessConfig};
use crate::broker::configuration::{self, Configuration, Document};
use crate::broker::health::Health;
use crate::broker::now_ms;
use crate::broker::scope::Scope;
use crate::broker::store::inspect::Reader;
use crate::config::ApiToken;
use axum::http::{HeaderMap, StatusCode, header};
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

use reqwest::{Client, Method, Response};
use rusqlite::Connection;
use serde_json::{Value, json};

use super::Deployment;
use crate::{
    broker::{api, operations::Statistics, store::actor::start_message_store},
    test_support::TestServer,
};

mod privileged_auth;

const TOKEN: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

async fn call(
    client: &Client,
    server: &TestServer,
    method: Method,
    route: &str,
    session: Option<&str>,
    csrf: Option<&str>,
    body: Option<Value>,
) -> Response {
    let url = server.endpoint.join(route).unwrap();
    let mut request = client
        .request(method, url.clone())
        .header(header::ORIGIN, url.origin().ascii_serialization());
    if let Some(session) = session {
        request = request.header(header::COOKIE, session);
    }
    if let Some(csrf) = csrf {
        request = request.header("x-csrf-token", csrf);
    }
    if let Some(body) = body {
        request = request.json(&body);
    }
    request.send().await.unwrap()
}

async fn json_body(response: Response, status: StatusCode) -> Value {
    let got = response.status();
    let raw = response.text().await.unwrap();
    assert_eq!(got, status, "{raw}");
    serde_json::from_str(&raw).unwrap()
}

fn cookie(response: &Response) -> String {
    response
        .headers()
        .get(header::SET_COOKIE)
        .unwrap()
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_owned()
}

#[tokio::test]
async fn administration_roles_inspection_redrive_and_revisions() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("broker.db");
    let (store, worker) = start_message_store(path.clone()).await.unwrap();
    let configuration =
        Configuration::start(Some((0, Document::default())), store.clone(), Vec::new())
            .await
            .unwrap();
    let stop = CancellationToken::new();
    let health = Health::default();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let origin = reqwest::Url::parse(&format!("http://{address}")).unwrap();
    let settings = Settings {
        origin: origin.clone(),
        recovery: Some((address, origin.clone())),
        assets: directory.path().to_path_buf(),
        oidc: None,
        outbound: Vec::new(),
        idle: Duration::from_secs(30 * 60),
        absolute: Duration::from_secs(8 * 60 * 60),
        privileged_auth: PrivilegedAuthentication::StepUp,
    };
    let token: ApiToken = TOKEN.parse().unwrap();
    let console = Console::new(
        settings,
        store.clone(),
        configuration.clone(),
        token.clone(),
        health.clone(),
        stop.clone(),
        Deployment {
            bind_address: address.to_string(),
            database: path.clone(),
            telemetry: Default::default(),
            version: env!("CARGO_PKG_VERSION"),
            amqp_enabled: false,
        },
    )
    .await
    .unwrap();
    let recovery = TestServer::from_listener(listener, console.clone().for_recovery().router());
    let public = TestServer::start(console.clone().router().merge(api::with_managed_access(
        store.clone(),
        token,
        stop.clone(),
        health,
        Statistics::default(),
        configuration.subscribe(),
    )))
    .await;
    let client = Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let login = call(
        &client,
        &recovery,
        Method::POST,
        "/admin/api/v1/session/bootstrap",
        None,
        None,
        Some(json!({"token":TOKEN})),
    )
    .await;
    assert_eq!(login.status(), StatusCode::NO_CONTENT);
    let admin = cookie(&login);
    assert!(
        login.headers()[header::SET_COOKIE]
            .to_str()
            .unwrap()
            .contains("HttpOnly")
    );
    assert_eq!(
        call(
            &client,
            &public,
            Method::GET,
            "/admin/api/v1/resources?kind=namespace",
            Some(&admin),
            None,
            None
        )
        .await
        .status(),
        StatusCode::UNAUTHORIZED
    );

    let auth = json_body(
        call(
            &client,
            &recovery,
            Method::GET,
            "/admin/api/v1/session",
            Some(&admin),
            None,
            None,
        )
        .await,
        StatusCode::OK,
    )
    .await;
    let csrf = auth["csrf"].as_str().unwrap();
    assert_eq!(auth["role"], "admin");
    let namespace = json!({"kind":"namespace", "namespace":"demo", "name":"demo"});
    assert_eq!(
        call(
            &client,
            &recovery,
            Method::POST,
            "/admin/api/v1/resources",
            Some(&admin),
            None,
            Some(namespace.clone())
        )
        .await
        .status(),
        StatusCode::FORBIDDEN
    );
    for resource in [
        namespace,
        json!({"kind":"topic","namespace":"demo","name":"events"}),
        json!({"kind":"subscription","namespace":"demo","topic":"events","name":"one","filters":["jobs.*"]}),
        json!({"kind":"subscription","namespace":"demo","topic":"events","name":"two","filters":["jobs.*"]}),
    ] {
        let response = call(
            &client,
            &recovery,
            Method::POST,
            "/admin/api/v1/resources",
            Some(&admin),
            Some(csrf),
            Some(resource),
        )
        .await;
        assert_eq!(
            response.status(),
            StatusCode::NO_CONTENT,
            "{}",
            response.text().await.unwrap()
        );
    }
    let retry = "/admin/api/v1/resources/retry-policy?kind=subscription&namespace=demo&topic=events&name=one";
    let settings = json!({"initialDelayMs":1500, "maxDelayMs":8500, "multiplier":1.5, "maxAttempts":10, "expectedRevision":1});
    for (method, body) in [
        (Method::PUT, settings.clone()),
        (Method::DELETE, json!({"expectedRevision":1})),
    ] {
        assert_eq!(
            call(
                &client,
                &recovery,
                method,
                retry,
                Some(&admin),
                None,
                Some(body)
            )
            .await
            .status(),
            StatusCode::FORBIDDEN
        );
    }
    let publish_body = json!({"subject":"jobs.requested","target":{"kind":"topic","name":"events"},
        "contentType":"text/plain","payloadBase64":"ZGVtbw==","deduplicationKey":"original"});
    let publish_url = public.endpoint.join("/v1/namespaces/demo/publish").unwrap();
    let published = client
        .post(publish_url.clone())
        .bearer_auth(TOKEN)
        .json(&publish_body)
        .send()
        .await
        .unwrap();
    let receipt = json_body(published, StatusCode::CREATED).await;
    let id = receipt["messageId"].as_str().unwrap();

    let identity = Identity {
        issuer: "https://issuer.example/".into(),
        subject: "viewer-1".into(),
        authenticated_at: None,
        local_generation: None,
    };
    let key = (identity.issuer.clone(), identity.subject.clone());
    console
        .shared
        .roles
        .write()
        .unwrap()
        .insert(key.clone(), Role::Viewer);
    let viewer = console
        .shared
        .sessions
        .new_session(identity, false, true)
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_owned();
    let session_info = json_body(
        call(
            &client,
            &public,
            Method::GET,
            "/admin/api/v1/session",
            Some(&viewer),
            None,
            None,
        )
        .await,
        StatusCode::OK,
    )
    .await;
    let read_csrf = session_info["csrf"].as_str().unwrap();
    let policy = json_body(
        call(
            &client,
            &public,
            Method::GET,
            retry,
            Some(&viewer),
            None,
            None,
        )
        .await,
        StatusCode::OK,
    )
    .await;
    assert_eq!(policy["maxAttempts"], 5);
    assert_eq!(
        call(
            &client,
            &public,
            Method::PUT,
            retry,
            Some(&viewer),
            Some(read_csrf),
            Some(settings)
        )
        .await
        .status(),
        StatusCode::FORBIDDEN
    );
    let list = json_body(call(&client, &public, Method::GET,
        &format!("/admin/api/v1/messages?namespace=demo&kind=topic&name=events&state=ready&id={id}&limit=1"),
        Some(&viewer), None, None).await, StatusCode::OK).await;
    assert_eq!(list["items"][0]["deliveryCount"], 2);
    let list = json_body(
        call(
            &client,
            &public,
            Method::GET,
            "/admin/api/v1/messages?namespace=demo&kind=subscription&name=events&subscription=one",
            Some(&viewer),
            None,
            None,
        )
        .await,
        StatusCode::OK,
    )
    .await;
    assert_eq!(list["items"][0]["attempt"], 0);
    let delivery = list["items"][0]["deliveryId"].as_str().unwrap();
    let detail = format!("/admin/api/v1/messages/{id}");
    let metadata = json_body(
        call(
            &client,
            &public,
            Method::GET,
            &detail,
            Some(&viewer),
            None,
            None,
        )
        .await,
        StatusCode::OK,
    )
    .await;
    assert!(metadata["payloadBase64"].is_null());
    assert_eq!(metadata["deliveries"].as_array().unwrap().len(), 2);
    let payload = format!("{detail}?payload=true");
    assert_eq!(
        call(
            &client,
            &public,
            Method::GET,
            &payload,
            Some(&viewer),
            None,
            None
        )
        .await
        .status(),
        StatusCode::FORBIDDEN
    );
    console
        .shared
        .roles
        .write()
        .unwrap()
        .insert(key.clone(), Role::Operator);
    assert_eq!(
        call(
            &client,
            &public,
            Method::DELETE,
            retry,
            Some(&viewer),
            Some(read_csrf),
            Some(json!({"expectedRevision":policy["revision"]}))
        )
        .await
        .status(),
        StatusCode::FORBIDDEN
    );
    let data = json_body(
        call(
            &client,
            &public,
            Method::GET,
            &payload,
            Some(&viewer),
            None,
            None,
        )
        .await,
        StatusCode::OK,
    )
    .await;
    assert_eq!(data["payloadBase64"], "ZGVtbw==");
    console.shared.roles.write().unwrap().remove(&key);
    assert_eq!(
        call(
            &client,
            &public,
            Method::GET,
            &detail,
            Some(&viewer),
            None,
            None
        )
        .await
        .status(),
        StatusCode::FORBIDDEN
    );

    let db = Connection::open(&path).unwrap();
    db.execute(
        "UPDATE deliveries SET state='dead_lettered', dead_letter_reason='max_attempts',
        dead_lettered_at_unix_ms=1000, attempt_count=5 WHERE id=?1",
        [delivery.parse::<i64>().unwrap()],
    )
    .unwrap();
    let redrive = format!("/admin/api/v1/deliveries/{delivery}/redrive");
    let first = json_body(
        call(
            &client,
            &recovery,
            Method::POST,
            &redrive,
            Some(&admin),
            Some(csrf),
            None,
        )
        .await,
        StatusCode::OK,
    )
    .await;
    let repeated = json_body(
        call(
            &client,
            &recovery,
            Method::POST,
            &redrive,
            Some(&admin),
            Some(csrf),
            None,
        )
        .await,
        StatusCode::OK,
    )
    .await;
    assert_eq!(first["existing"], false);
    assert_eq!(repeated["existing"], true);
    assert_eq!(first["deliveryId"], repeated["deliveryId"]);
    let inventory = db
        .prepare("SELECT subscription_name,state,attempt_count FROM deliveries ORDER BY id")
        .unwrap()
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, i64>(2)?,
            ))
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(
        inventory,
        [
            ("one".into(), "dead_lettered".into(), 5),
            ("two".into(), "available".into(), 0),
            ("one".into(), "available".into(), 0)
        ]
    );

    let other: i64 = db
        .query_row(
            "SELECT id FROM deliveries WHERE subscription_name='two'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    db.execute(
        "UPDATE deliveries SET state='dead_lettered', dead_letter_reason='max_attempts',
         dead_lettered_at_unix_ms=1000, attempt_count=5 WHERE id=?1",
        [other],
    )
    .unwrap();
    let bulk = "/admin/api/v1/dead-letters/redrive";
    let selection = json!({"deliveryIds":[other.to_string(),delivery],"removeSource":true});
    let run_bulk = |body: Value| {
        call(
            &client,
            &recovery,
            Method::POST,
            bulk,
            Some(&admin),
            Some(csrf),
            Some(body),
        )
    };
    assert_eq!(
        run_bulk(json!({"deliveryIds":[delivery,delivery],"removeSource":true}))
            .await
            .status(),
        StatusCode::BAD_REQUEST
    );
    db.execute_batch(&format!(
        "CREATE TRIGGER reject_removal BEFORE UPDATE OF removed_at_ms ON admin_redrives
         WHEN NEW.source_delivery={} BEGIN SELECT RAISE(ABORT, 'injected failure'); END;",
        delivery.parse::<i64>().unwrap()
    ))
    .unwrap();
    assert_eq!(
        run_bulk(selection.clone()).await.status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    let markers = || {
        db.query_row(
            "SELECT count(*), count(removed_at_ms) FROM admin_redrives",
            [],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
        )
        .unwrap()
    };
    assert_eq!(markers(), (1, 0));
    assert_eq!(
        db.query_row("SELECT count(*) FROM deliveries", [], |row| row
            .get::<_, i64>(0))
            .unwrap(),
        3
    );
    db.execute_batch("DROP TRIGGER reject_removal").unwrap();
    let mixed = json!({"deliveryIds":[other.to_string(),delivery,first["deliveryId"],"999999"],"removeSource":true});
    let outcomes = json_body(run_bulk(mixed).await, StatusCode::OK).await;
    let results = outcomes["results"].as_array().unwrap();
    assert_eq!(
        results
            .iter()
            .map(|result| result["status"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["created", "existing", "not_dead_lettered", "missing"]
    );
    assert_eq!(results[1]["deliveryId"], first["deliveryId"]);
    assert_eq!(results[0]["removed"], true);
    assert_eq!(results[1]["removed"], true);
    let retried = json_body(run_bulk(selection).await, StatusCode::OK).await;
    assert_eq!(retried["results"][0]["status"], "existing");
    assert_eq!(
        retried["results"][0]["deliveryId"],
        results[0]["deliveryId"]
    );
    assert_eq!(markers(), (2, 2));
    for sub in ["one", "two"] {
        let visible = json_body(call(&client, &recovery, Method::GET,
            &format!("/admin/api/v1/messages?namespace=demo&kind=subscription&name=events&subscription={sub}"),
            Some(&admin), None, None).await, StatusCode::OK).await;
        assert_eq!(visible["items"].as_array().unwrap().len(), 1);
        assert_eq!(visible["items"][0]["state"], "available");
        let response = client
            .post(
                public
                    .endpoint
                    .join("/v1/namespaces/demo/dead-letters/query")
                    .unwrap(),
            )
            .bearer_auth(TOKEN)
            .json(&json!({"target":{"kind":"subscription","topic":"events","subscription":sub}}))
            .send()
            .await
            .unwrap();
        let dead_letters = json_body(response, StatusCode::OK).await;
        assert_eq!(dead_letters["deadLetters"], json!([]));
        assert_eq!(
            json!(
                Reader::new(path.clone())
                    .target(Scope {
                        namespace: Some("demo".into()),
                        kind: Some("subscription".into()),
                        name: Some("events".into()),
                        subscription: Some(sub.into()),
                    })
                    .await
                    .unwrap()
                    .unwrap()
                    .counts
            )["deadLettered"],
            0
        );
    }
    let history = json_body(
        call(
            &client,
            &recovery,
            Method::GET,
            &detail,
            Some(&admin),
            None,
            None,
        )
        .await,
        StatusCode::OK,
    )
    .await;
    assert!(
        history["deliveries"]
            .as_array()
            .unwrap()
            .iter()
            .all(|delivery| delivery["removedAtMs"].is_i64())
    );
    let replayed_publish = client
        .post(publish_url)
        .bearer_auth(TOKEN)
        .json(&publish_body)
        .send()
        .await
        .unwrap();
    let replayed_publish = json_body(replayed_publish, StatusCode::OK).await;
    assert_eq!(replayed_publish["messageId"], receipt["messageId"]);
    assert_eq!(replayed_publish["deliveryCount"], 2);

    let config_api = "/admin/api/v1/configuration";
    let config = json_body(
        call(
            &client,
            &recovery,
            Method::GET,
            config_api,
            Some(&admin),
            None,
            None,
        )
        .await,
        StatusCode::OK,
    )
    .await;
    let stale = config["configuration"].clone();
    let mut next = stale.clone();
    next["document"]["historyTargets"] = json!([{"namespace":"demo","target":"topic:events"}]);
    let updated = json_body(
        call(
            &client,
            &recovery,
            Method::PUT,
            config_api,
            Some(&admin),
            Some(csrf),
            Some(next),
        )
        .await,
        StatusCode::OK,
    )
    .await;
    assert_eq!(updated["revision"], 2);
    assert_eq!(
        call(
            &client,
            &recovery,
            Method::PUT,
            config_api,
            Some(&admin),
            Some(csrf),
            Some(stale)
        )
        .await
        .status(),
        StatusCode::CONFLICT
    );
    assert_eq!(configuration::stored(&path).unwrap().unwrap().0, 2);
    let audit = json_body(
        call(
            &client,
            &recovery,
            Method::GET,
            "/admin/api/v1/audit",
            Some(&admin),
            None,
            None,
        )
        .await,
        StatusCode::OK,
    )
    .await;
    assert_eq!(audit["items"][0]["action"], "configuration.apply");
    assert!(
        audit["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|entry| entry["action"] == "message.payload")
    );

    stop.cancel();
    public.shutdown().await;
    recovery.shutdown().await;
    drop(console);
    drop(configuration);
    drop(store);
    worker.join().await.unwrap();
}

#[tokio::test]
async fn administration_target_filters_namespaces_and_invalidates_sessions_on_policy_change() {
    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("broker.db");
    let (store, worker) = start_message_store(database.clone()).await.unwrap();
    for namespace in ["demo", "private"] {
        store
            .create_namespace(namespace.parse().unwrap())
            .await
            .unwrap();
    }
    {
        let mut connection = Connection::open(&database).unwrap();
        let transaction = connection.transaction().unwrap();
        for index in 0..=100 {
            transaction
                .execute(
                    "INSERT INTO queues (namespace, name) VALUES ('demo', ?1)",
                    [format!("jobs-{index:03}")],
                )
                .unwrap();
        }
        transaction
            .execute(
                "INSERT INTO queues (namespace, name) VALUES ('private', 'jobs')",
                [],
            )
            .unwrap();
        transaction.commit().unwrap();
    }

    let auth = federated_config(directory.path());
    let management = auth.management.as_ref().unwrap();
    let settings = Settings::for_target(&management.origin, &management.oidc).unwrap();
    let policy = Access::start(store.clone(), auth).await.unwrap();
    let grant = r#"version = 1
[[console_grants]]
issuer = "https://issuer.example/"
subject = "operator"
role = "operator"
scope = "namespace"
namespace = "demo"
"#;
    let revision = policy
        .apply(0, grant.to_owned(), "test".into())
        .await
        .unwrap();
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
        None,
        Health::default(),
        stop.clone(),
        Deployment {
            bind_address: "127.0.0.1:3001".into(),
            database,
            telemetry: Default::default(),
            version: env!("CARGO_PKG_VERSION"),
            amqp_enabled: false,
        },
    )
    .await
    .unwrap();
    let session = console
        .shared
        .sessions
        .replace_session(
            Identity {
                issuer: "https://issuer.example/".into(),
                subject: "operator".into(),
                authenticated_at: Some((now_ms() / 1000) as u64),
                local_generation: None,
            },
            false,
            true,
            Some(revision),
            &HeaderMap::new(),
        )
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_owned();
    let server = TestServer::start(console.clone().router()).await;
    let client = Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let callback = call(
        &Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap(),
        &server,
        Method::GET,
        "/admin/api/v1/session/callback?error=access_denied",
        None,
        None,
        None,
    )
    .await;
    assert_eq!(callback.status(), StatusCode::SEE_OTHER);
    assert_eq!(callback.headers()[header::LOCATION], "/admin/?auth=failed");

    let namespaces = "/admin/api/v1/resources?kind=namespace";
    let items = json_body(
        call(
            &client,
            &server,
            Method::GET,
            namespaces,
            Some(&session),
            None,
            None,
        )
        .await,
        StatusCode::OK,
    )
    .await;
    assert_eq!(items["items"].as_array().unwrap().len(), 1);
    assert_eq!(items["items"][0]["namespace"], "demo");
    assert!(items["items"][0].get("counts").is_none());
    assert!(items["sampledAtMs"].is_null());

    for (ns, name, status) in [
        ("demo", "jobs-000", StatusCode::OK),
        ("private", "jobs", StatusCode::FORBIDDEN),
    ] {
        let path =
            format!("/admin/api/v1/resources/retry-policy?kind=queue&namespace={ns}&name={name}");
        assert_eq!(
            call(
                &client,
                &server,
                Method::GET,
                &path,
                Some(&session),
                None,
                None
            )
            .await
            .status(),
            status
        );
    }
    let queues = "/admin/api/v1/resources?kind=queue&counts=true";
    for (route, start, end, next) in [
        (queues, 0, 100, json!("demo/jobs-099")),
        (
            "/admin/api/v1/resources?kind=queue&counts=true&after=demo/jobs-099",
            100,
            101,
            Value::Null,
        ),
    ] {
        let page = json_body(
            call(
                &client,
                &server,
                Method::GET,
                route,
                Some(&session),
                None,
                None,
            )
            .await,
            StatusCode::OK,
        )
        .await;
        let rows = page["items"].as_array().unwrap();
        assert_eq!(rows.len(), end - start);
        assert_eq!(page["nextAfter"], next);
        assert!(page["sampledAtMs"].is_i64());
        for (index, row) in (start..end).zip(rows) {
            assert_eq!(
                *row,
                json!({
                    "kind": "queue", "namespace": "demo", "name": format!("jobs-{index:03}"),
                    "topic": null, "filters": [], "counts": { "pending": 0, "deadLettered": 0 },
                    "deliveryState": { "paused": false, "pausedSinceMs": null }
                })
            );
        }
    }
    for (namespace, queue) in [("demo", "jobs-000"), ("private", "jobs")] {
        use crate::broker::message::{MessageHeaders, MessageMetadata, NewMessage, PublishTarget};
        let metadata = MessageMetadata::try_new(
            MessageHeaders::try_from_entries(Vec::new()).unwrap(),
            None,
            None,
        )
        .unwrap();
        let publication = NewMessage::try_new(
            PublishTarget::Queue(queue.parse().unwrap()),
            "job.scheduled".parse().unwrap(),
            "text/plain".parse().unwrap(),
            bytes::Bytes::from_static(b"job"),
            metadata,
        )
        .unwrap()
        .with_schedule(now_ms() + 60_000);
        store
            .publish(namespace.parse().unwrap(), publication)
            .await
            .unwrap();
    }
    let scheduled = json_body(
        call(
            &client,
            &server,
            Method::GET,
            "/admin/api/v1/messages?state=scheduled",
            Some(&session),
            None,
            None,
        )
        .await,
        StatusCode::OK,
    )
    .await;
    assert_eq!(scheduled["items"].as_array().unwrap().len(), 1);
    assert_eq!(scheduled["items"][0]["namespace"], "demo");
    assert_eq!(scheduled["items"][0]["status"], "scheduled");
    assert!(scheduled["items"][0]["scheduledAtMs"].is_i64());

    let session_info = json_body(
        call(
            &client,
            &server,
            Method::GET,
            "/admin/api/v1/session",
            Some(&session),
            None,
            None,
        )
        .await,
        StatusCode::OK,
    )
    .await;
    assert_eq!(
        session_info["namespaceRoles"],
        json!({ "demo": "operator" })
    );
    assert!(session_info["brokerRole"].is_null());
    for route in [
        "/admin/api/v1/resources?kind=queue&namespace=private&counts=true",
        "/admin/api/v1/messages?namespace=private&state=scheduled",
        "/admin/api/v1/keys?namespace=demo",
        "/admin/api/v1/telemetry/live?namespace=private",
        "/admin/api/v1/telemetry/history",
        "/admin/api/v1/telemetry/history?minutes=15&aggregation=overview",
        "/admin/api/v1/telemetry/diagnostics?kind=log&component=storage&fromMs=1&toMs=2",
    ] {
        let response = call(
            &client,
            &server,
            Method::GET,
            route,
            Some(&session),
            None,
            None,
        )
        .await;
        assert_eq!(response.status(), StatusCode::FORBIDDEN, "{route}");
    }
    let stream = call(
        &client,
        &server,
        Method::GET,
        "/admin/api/v1/telemetry/live?namespace=demo",
        Some(&session),
        None,
        None,
    )
    .await;
    assert_eq!(stream.status(), StatusCode::OK);
    let mut stream = stream;
    let sample = stream.chunk().await.unwrap().unwrap();
    assert!(
        std::str::from_utf8(&sample)
            .unwrap()
            .contains("\"scope\":\"demo/all\"")
    );
    assert!(!std::str::from_utf8(&sample).unwrap().contains("\"global\""));

    let revoked = policy
        .apply(revision, "version = 1".into(), "test".into())
        .await
        .unwrap();
    policy
        .apply(revoked, grant.into(), "test".into())
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(1), stream.chunk())
            .await
            .unwrap()
            .unwrap()
            .is_none()
    );
    let response = call(
        &client,
        &server,
        Method::GET,
        namespaces,
        Some(&session),
        None,
        None,
    )
    .await;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

    stop.cancel();
    server.shutdown().await;
    drop(console);
    drop(configuration);
    drop(policy);
    drop(store);
    worker.join().await.unwrap();
}

fn federated_config(directory: &std::path::Path) -> Arc<AccessConfig> {
    let auth_file = directory.join("auth.toml");
    let secret_file = directory.join("oidc-secret");
    std::fs::write(&secret_file, "local-test-secret").unwrap();
    std::fs::write(
        &auth_file,
        format!(
            r#"version = 1
[data.api_keys]
enabled = true
max_ttl = "2160h"
[management]
bind_addr = "127.0.0.1:3001"
origin = "https://console.example"
[management.oidc]
issuer = "https://issuer.example/"
client_id = "console"
client_secret_file = "{}"
idle_timeout = "30m"
absolute_timeout = "8h"
privileged_max_auth_age = "5m"
privileged_acr = "strong"
[management.oauth2]
issuer = "https://issuer.example/"
jwks_url = "https://issuer.example/jwks"
audience = "https://console.example"
max_token_ttl = "5m"
[control]
socket = "{}/control.sock"
allowed_uids = [20001]
"#,
            secret_file.display(),
            directory.display(),
        ),
    )
    .unwrap();
    Arc::new(AccessConfig::load(&auth_file).unwrap())
}
