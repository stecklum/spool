use crate::broker::store::LATEST_SCHEMA_VERSION;
use std::{env, fs, net::SocketAddrV4, path::PathBuf};

use axum::Router;
use rusqlite::{Connection, types::Value as SqlValue};

use crate::broker::{
    crash_support::{
        CrashPoint, CrashProcess, REPETITIONS, assert_database_integrity, isolated_command, signal,
    },
    message::{EntityName, PublishTarget},
    resource::EntityKey,
    store::SqliteMessageStore,
};

use super::*;

const RECEIVE: &str = "/v1/namespaces/demo/receive";
const DELIVERIES: &str = "/v1/namespaces/demo/deliveries";

pub(in crate::broker) fn run_publish_crash(path: &Path) {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let broker = HttpBroker::start(path).await;
            signal("HTTP", broker.server.endpoint.as_str());
            std::future::pending::<()>().await;
        });
}

fn client() -> Client {
    Client::builder()
        .no_proxy()
        .timeout(TEST_TIMEOUT)
        .build()
        .unwrap()
}

fn queue_fixture(path: &Path) -> SqliteMessageStore {
    let mut store = SqliteMessageStore::open(path).unwrap();
    let namespace: EntityName = "demo".parse().unwrap();
    store.create_namespace(&namespace).unwrap();
    for queue in ["jobs", "blocked"] {
        store
            .create_entity(&EntityKey::new(
                namespace.clone(),
                PublishTarget::Queue(queue.parse().unwrap()),
            ))
            .unwrap();
    }
    store
}

fn publication(key: &str, payload: &[u8]) -> Value {
    json!({
        "target": {"kind": "queue", "name": "jobs"}, "subject": "jobs.crash",
        "contentType": "application/octet-stream", "payloadBase64": STANDARD.encode(payload),
        "deduplicationKey": key
    })
}

async fn post(client: &Client, address: &Url, token: &str, route: &str, body: &Value) -> Response {
    client
        .post(address.join(route).unwrap())
        .bearer_auth(token)
        .json(body)
        .send()
        .await
        .unwrap()
}

fn committed_receipts(db: &Connection) -> Vec<(String, String, i64, i64)> {
    db.prepare(
        "SELECT p.deduplication_key, CAST(m.id AS TEXT), m.accepted_at_unix_ms, count(d.id)
        FROM messages m JOIN publish_deduplication p ON m.id=p.message_id
        JOIN deliveries d ON d.message_id=m.id GROUP BY m.id, p.deduplication_key ORDER BY m.id",
    )
    .unwrap()
    .query_map([], |row| {
        Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
    })
    .unwrap()
    .collect::<rusqlite::Result<Vec<_>>>()
    .unwrap()
}

fn receipt(body: &Value, key: &str) -> (String, String, i64, i64) {
    (
        key.into(),
        body["messageId"].as_str().unwrap().into(),
        body["acceptedAtUnixMs"].as_i64().unwrap(),
        body["deliveryCount"].as_i64().unwrap(),
    )
}

#[tokio::test]
#[ignore = "isolated crash process"]
async fn crash_parent_preserves_committed_publish_without_response() {
    for _ in 0..REPETITIONS {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("spool.db");
        drop(queue_fixture(&path));

        let point = CrashPoint::AfterPublishCommit;
        let mut child = CrashProcess::checkpoint_child(&path, point);
        let address = child.wait_for("test HTTP listener", |line| {
            line.strip_prefix("SPOOL_CRASH_HTTP ").map(str::to_owned)
        });
        let kill = tokio::task::spawn_blocking(move || {
            child.wait_ready(point);
            child.kill();
        });
        let body = publication("stable", b"committed");
        let publish_url = Url::parse(&address).unwrap().join(DEMO_PUBLISH).unwrap();
        let response = client()
            .post(publish_url)
            .bearer_auth(TEST_TOKEN)
            .json(&body)
            .send()
            .await;
        let killed = kill.await;
        let error = response.unwrap_err();
        assert!(
            !error.is_timeout(),
            "expected a lost connection rather than a client timeout"
        );
        killed.unwrap();

        let db = Connection::open(&path).unwrap();
        assert_database_integrity(&db, LATEST_SCHEMA_VERSION);
        let original = committed_receipts(&db);
        assert_eq!(original.len(), 1);
        assert_eq!(original[0].3, 1);
        drop(db);

        let restarted = HttpBroker::start(&path).await;
        let replay = ok_json(restarted.post(DEMO_PUBLISH, body).await, StatusCode::OK).await;
        assert_eq!(replay["outcome"], "existing");
        assert_eq!([receipt(&replay, "stable")], original.as_slice());
        assert_api_error(
            restarted
                .post(DEMO_PUBLISH, publication("stable", b"changed"))
                .await,
            StatusCode::CONFLICT,
            "deduplication_conflict",
        )
        .await;
        restarted.stop().await;
        let db = Connection::open(&path).unwrap();
        assert_database_integrity(&db, LATEST_SCHEMA_VERSION);
        assert_eq!(committed_receipts(&db), original);
        assert!(
            db.query_row(
                "SELECT (SELECT count(*) FROM messages)=1 AND (SELECT count(*) FROM deliveries)=1
                         AND (SELECT count(*) FROM publish_deduplication)=1",
                [],
                |row| row.get::<_, bool>(0),
            )
            .unwrap()
        );
    }
    println!(
        "AfterPublishCommit: {REPETITIONS}/{REPETITIONS} lost HTTP responses, original receipts and preserved deduplication conflicts"
    );
}

fn release_binary() -> PathBuf {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let target =
        env::var_os("CARGO_TARGET_DIR").map_or_else(|| root.join("target"), |path| root.join(path));
    let binary = env::var_os("SPOOL_RELEASE_BINARY").map_or_else(
        || {
            target
                .join("release")
                .join(format!("spool{}", env::consts::EXE_SUFFIX))
        },
        PathBuf::from,
    );
    assert!(
        binary.is_file(),
        "build the release broker with cargo build --release or set SPOOL_RELEASE_BINARY"
    );
    binary.canonicalize().unwrap()
}

fn start_release(
    binary: &Path,
    database: &Path,
    policy: &Path,
    bootstrap: &str,
    otlp: &Url,
) -> (CrashProcess, Url) {
    let mut command = isolated_command(binary);
    command
        .current_dir(database.parent().unwrap())
        .env("SPOOL_BIND_ADDR", "127.0.0.1:0")
        .env("SPOOL_BROKER_DB", database)
        .env("SPOOL_API_TOKEN", bootstrap)
        .env("SPOOL_AUTHORIZATION_CONFIG", policy)
        .env("OTEL_EXPORTER_OTLP_ENDPOINT", otlp.as_str())
        .env("RUST_LOG", "spool=info")
        .env("NO_COLOR", "1");
    let mut child = CrashProcess::spawn(&mut command);
    let address = child.wait_for("release broker listening", |line| {
        if !line.contains("broker listening") {
            return None;
        }
        let address = line.rsplit_once("127.0.0.1:")?.1;
        let digits = address.bytes().take_while(u8::is_ascii_digit).count();
        format!("127.0.0.1:{}", &address[..digits])
            .parse::<SocketAddrV4>()
            .ok()
            .filter(|address| address.port() != 0)
            .map(|address| format!("http://{address}"))
    });
    (child, Url::parse(&address).unwrap())
}

fn deliveries(db: &Connection) -> Vec<Vec<SqlValue>> {
    let mut query = db.prepare("SELECT * FROM deliveries ORDER BY id").unwrap();
    let columns = query.column_count();
    query
        .query_map([], |row| (0..columns).map(|index| row.get(index)).collect())
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap()
}

async fn publish_after_throttle(
    client: &Client,
    address: &Url,
    token: &str,
    body: &Value,
) -> Response {
    for _ in 0..6 {
        let response = post(client, address, token, DEMO_PUBLISH, body).await;
        if response.status() != StatusCode::TOO_MANY_REQUESTS {
            return response;
        }
        let delay: u64 = response.headers()["retry-after"]
            .to_str()
            .unwrap()
            .parse()
            .unwrap();
        assert_api_error(response, StatusCode::TOO_MANY_REQUESTS, "rate_limited").await;
        tokio::time::sleep(Duration::from_secs(delay)).await;
    }
    panic!("publish remained rate limited");
}

fn settlement(delivery: &Value) -> Value {
    json!({"deliveryId":delivery["deliveryId"], "leaseToken":delivery["lease"]["token"]})
}

#[tokio::test]
#[ignore = "isolated release broker crash process; requires cargo build --release"]
async fn crash_parent_restarts_release_broker_without_losing_acknowledged_messages() {
    let binary = release_binary();
    // Keep telemetry on a private loopback address. Both broker processes exit by SIGKILL.
    let otlp = TestServer::start(Router::new()).await;
    for _ in 0..REPETITIONS {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("spool.db");
        let policy = dir.path().join("authorization.toml");
        fs::write(
            &policy,
            r#"
            [[applications]]
            namespace = "demo"
            application = "producer"
            publish = ["queue:jobs"]
            [[applications]]
            namespace = "demo"
            application = "consumer"
            consume = ["queue:jobs"]
        "#,
        )
        .unwrap();
        let mut store = queue_fixture(&path);
        let ns: EntityName = "demo".parse().unwrap();
        let issue = |store: &mut SqliteMessageStore, application: &str| {
            store
                .create_api_key(&ns, application.parse().unwrap())
                .unwrap()
                .credential
        };
        let producer = issue(&mut store, "producer").to_wire_string();
        let consumer = issue(&mut store, "consumer").to_wire_string();
        let revoked_key = issue(&mut store, "producer");
        let revoked_id = revoked_key.id().to_wire_string();
        let revoked = revoked_key.to_wire_string();
        let bootstrap = format!(
            "{}{}",
            uuid::Uuid::new_v4().simple(),
            uuid::Uuid::new_v4().simple()
        );
        drop(store);

        let (broker, address) = start_release(&binary, &path, &policy, &bootstrap, &otlp.endpoint);
        let client = client();
        let mut acknowledged = Vec::with_capacity(100);
        for index in 0..100 {
            let key = format!("message-{index}");
            let body = ok_json(
                publish_after_throttle(&client, &address, &producer, &publication(&key, b"work"))
                    .await,
                StatusCode::CREATED,
            )
            .await;
            assert_eq!(body["outcome"], "created");
            acknowledged.push(receipt(&body, &key));
        }
        let receive = json!({"target":{"kind":"queue","name":"jobs"},"limit":4});
        let four = ok_json(
            post(&client, &address, &consumer, RECEIVE, &receive).await,
            StatusCode::OK,
        )
        .await;
        let four = four["deliveries"].as_array().unwrap();
        assert_eq!(four.len(), 4);
        assert!(four.iter().all(|delivery| delivery["attemptCount"] == 1));
        let first = four[0]["deliveryId"].as_str().unwrap();
        assert_eq!(
            post(
                &client,
                &address,
                &consumer,
                &format!("{DELIVERIES}/{first}/complete"),
                &json!({"leaseToken":four[0]["lease"]["token"]})
            )
            .await
            .status(),
            StatusCode::NO_CONTENT
        );
        let completed = ok_json(
            post(
                &client,
                &address,
                &consumer,
                &format!("{DELIVERIES}/complete-batch"),
                &json!({"settlements":[settlement(&four[1])]}),
            )
            .await,
            StatusCode::OK,
        )
        .await;
        assert_eq!(
            completed["results"],
            json!([{"deliveryId":four[1]["deliveryId"],"status":"completed"}])
        );
        let repeat = publication("message-0", b"work");
        // The second key shares the producer application's rate budget.
        let before_revoke = publish_after_throttle(&client, &address, &revoked, &repeat).await;
        assert_eq!(before_revoke.status(), StatusCode::OK);
        let revoke = format!("/v1/namespaces/demo/api-keys/{revoked_id}/revoke");
        assert_eq!(
            post(&client, &address, &bootstrap, &revoke, &json!({}))
                .await
                .status(),
            StatusCode::NO_CONTENT
        );

        let db = Connection::open(&path).unwrap();
        let original = deliveries(&db);
        assert_eq!(committed_receipts(&db), acknowledged);
        let counts: Vec<(String, i64)> = db
            .prepare("SELECT state, count(*) FROM deliveries GROUP BY state ORDER BY state")
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(
            counts,
            [
                ("available".into(), 96),
                ("completed".into(), 2),
                ("leased".into(), 2)
            ]
        );
        drop(db);
        broker.kill();

        let db = Connection::open(&path).unwrap();
        assert_database_integrity(&db, LATEST_SCHEMA_VERSION);
        assert_eq!(deliveries(&db), original);
        assert_eq!(committed_receipts(&db), acknowledged);
        drop(db);

        let (broker, address) = start_release(&binary, &path, &policy, &bootstrap, &otlp.endpoint);
        let replay = ok_json(
            post(&client, &address, &producer, DEMO_PUBLISH, &repeat).await,
            StatusCode::OK,
        )
        .await;
        assert_eq!(replay["outcome"], "existing");
        assert_eq!(receipt(&replay, "message-0"), acknowledged[0]);
        assert_api_error(
            post(&client, &address, &revoked, DEMO_PUBLISH, &repeat).await,
            StatusCode::UNAUTHORIZED,
            "unauthorized",
        )
        .await;
        for (token, route, body) in [
            (&producer, RECEIVE, &receive),
            (&consumer, DEMO_PUBLISH, &repeat),
        ] {
            assert_api_error(
                post(&client, &address, token, route, body).await,
                StatusCode::FORBIDDEN,
                "forbidden",
            )
            .await;
        }
        let mut blocked = repeat.clone();
        blocked["target"]["name"] = json!("blocked");
        assert_api_error(
            post(&client, &address, &producer, DEMO_PUBLISH, &blocked).await,
            StatusCode::FORBIDDEN,
            "forbidden",
        )
        .await;
        let more = ok_json(
            post(&client, &address, &consumer, RECEIVE, &receive).await,
            StatusCode::OK,
        )
        .await;
        assert_eq!(more["deliveries"].as_array().unwrap().len(), 4);
        for new in more["deliveries"].as_array().unwrap() {
            assert!(
                four.iter()
                    .all(|previous| previous["deliveryId"] != new["deliveryId"])
            );
        }
        let old = &four[2];
        let id = old["deliveryId"].as_str().unwrap();
        assert_eq!(
            post(
                &client,
                &address,
                &consumer,
                &format!("{DELIVERIES}/{id}/complete"),
                &json!({"leaseToken":old["lease"]["token"]})
            )
            .await
            .status(),
            StatusCode::NO_CONTENT
        );
        broker.kill();
        let db = Connection::open(&path).unwrap();
        assert_database_integrity(&db, LATEST_SCHEMA_VERSION);
        assert_eq!(committed_receipts(&db), acknowledged);
        assert_eq!(
            db.query_row(
                "SELECT count(*) FROM deliveries WHERE state='completed'",
                [],
                |row| row.get::<_, i64>(0)
            )
            .unwrap(),
            3
        );
    }
    otlp.shutdown().await;
    println!(
        "Release broker: {REPETITIONS}/{REPETITIONS} restarts, 100 acknowledged publishes per run, intact settlements and active leases, revocation and ACLs"
    );
}
