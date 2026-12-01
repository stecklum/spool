use reqwest::{Client, Method, Response};
use rusqlite::Connection;
use serde_json::{Value, json};

use super::*;
use crate::{
    broker::{api, operations::Statistics, store::actor::start_message_store},
    test_support::TestServer,
};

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
            telemetry: "off".into(),
            version: env!("CARGO_PKG_VERSION"),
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
        configuration.active.subscribe(),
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
    let published = client
        .post(public.endpoint.join("/v1/namespaces/demo/publish").unwrap())
        .bearer_auth(TOKEN)
        .json(
            &json!({"subject":"jobs.requested","target":{"kind":"topic","name":"events"},
            "contentType":"text/plain","payloadBase64":"ZGVtbw==","deduplicationKey":"original"}),
        )
        .send()
        .await
        .unwrap();
    let receipt = json_body(published, StatusCode::CREATED).await;
    let id = receipt["messageId"].as_str().unwrap();

    let identity = Identity {
        issuer: "https://issuer.example/".into(),
        subject: "viewer-1".into(),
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
