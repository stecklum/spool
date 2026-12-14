use crate::broker::store::LATEST_SCHEMA_VERSION;
use std::{fs, process::Command};

use rusqlite::Connection;

use crate::broker::crash_support::assert_database_integrity;

use super::*;

const RECEIVE: &str = "/v1/namespaces/demo/receive";

async fn issue_key(broker: &HttpBroker, application: &str) -> Value {
    ok_json(
        broker
            .post(
                "/v1/namespaces/demo/api-keys",
                json!({"application": application}),
            )
            .await,
        StatusCode::CREATED,
    )
    .await
}

async fn revoke(broker: &HttpBroker, key: &Value) {
    let id = key["keyId"].as_str().unwrap();
    assert_eq!(
        broker
            .post(
                &format!("/v1/namespaces/demo/api-keys/{id}/revoke"),
                json!({})
            )
            .await
            .status(),
        StatusCode::NO_CONTENT
    );
}

fn job(key: &str) -> Value {
    let mut body = valid_publish();
    body["target"] = json!({"kind":"queue","name":"jobs"});
    body["deduplicationKey"] = json!(key);
    body.as_object_mut().unwrap().remove("ttlMs");
    body
}

#[tokio::test]
async fn manual_retention_requires_the_preview_for_the_requested_page() {
    let dir = tempfile::tempdir().unwrap();
    let broker = HttpBroker::start(&dir.path().join("store.db")).await;
    broker.namespace("demo").await;
    let path = "/v1/namespaces/demo/maintenance/prune";
    let mut page =
        json!({"completedBeforeUnixMs":0,"afterMessageId":"0","scanLimit":100,"dryRun":true});
    let preview = ok_json(broker.post(path, page.clone()).await, StatusCode::OK).await;
    page["dryRun"] = json!(false);
    assert_eq!(
        broker.post(path, page.clone()).await.status(),
        StatusCode::BAD_REQUEST
    );
    page["previewToken"] = preview["previewToken"].clone();
    page["afterMessageId"] = json!("1");
    assert_eq!(
        broker.post(path, page.clone()).await.status(),
        StatusCode::CONFLICT
    );
    page["afterMessageId"] = json!("0");
    let applied = ok_json(broker.post(path, page).await, StatusCode::OK).await;
    assert_eq!(applied["deletedMessages"], 0);
    assert!(applied.get("previewToken").is_none());
    broker.stop().await;
}

#[tokio::test]
#[ignore = "requires a built spoolctl binary"]
async fn broker_backup_can_be_restored_consistently() {
    let dir = tempfile::tempdir().unwrap();
    let source_path = dir.path().join("source.db");
    // Start with an existing database. The broker applies migration 24
    // and later migrations while preserving the operator's lookup index.
    let previous = crate::broker::store::database_at_version(&source_path, 23);
    previous
        .execute_batch("CREATE INDEX operator_lookup ON messages(subject)")
        .unwrap();
    drop(previous);
    let destination = dir.path().join("backups with spaces");
    let config = r#"
        [[applications]]
        namespace = "demo"
        application = "worker"
        publish = ["queue:jobs"]
        consume = ["queue:jobs"]
    "#;
    let source =
        HttpBroker::start_with_policy(&source_path, None, authorization_policy(config), |_| {})
            .await;
    source.namespace("demo").await;
    source.queue("demo", "jobs").await;
    let worker = issue_key(&source, "worker").await;
    let token = worker["apiKey"].as_str().unwrap();
    let revoked_before = issue_key(&source, "worker").await;
    let revoked_after = issue_key(&source, "worker").await;
    revoke(&source, &revoked_before).await;

    let original = ok_json(
        oauth2::post(&source, token, DEMO_PUBLISH, job("stable")).await,
        StatusCode::CREATED,
    )
    .await;
    let receive = json!({"target":{"kind":"queue","name":"jobs"},"limit":1});
    let reserved = ok_json(
        oauth2::post(&source, token, RECEIVE, receive.clone()).await,
        StatusCode::OK,
    )
    .await;
    let lease = &reserved["deliveries"][0];
    assert_eq!(lease["attemptCount"], 1);
    assert!(source_path.with_extension("db-wal").exists());

    let topics = "/v1/namespaces/demo/topics";
    assert_eq!(
        source.post(topics, json!({"name":"work"})).await.status(),
        StatusCode::CREATED
    );
    for name in ["audit", "mail"] {
        let response = source
            .post(
                &format!("{topics}/work/subscriptions"),
                json!({"name":name, "filters":["jobs.*"]}),
            )
            .await;
        assert_eq!(response.status(), StatusCode::CREATED);
    }
    let mut publication = job("fanout");
    publication["target"] = json!({"kind":"topic","name":"work"});
    let receipt = ok_json(
        source.post(DEMO_PUBLISH, publication).await,
        StatusCode::CREATED,
    )
    .await;
    assert_eq!(receipt["deliveryCount"], 2);

    fs::create_dir(&destination).unwrap();
    let backup = destination.join("backup.db");
    let command_result = tokio::task::spawn_blocking(move || {
        let profile = if cfg!(debug_assertions) {
            "debug"
        } else {
            "release"
        };
        let cli = std::path::PathBuf::from(
            std::env::var_os("CARGO_TARGET_DIR").unwrap_or_else(|| "target".into()),
        )
        .join(profile)
        .join("spoolctl")
        .canonicalize()
        .expect("build spoolctl first");
        let result = Command::new(&cli)
            .current_dir(&destination)
            .args(["backup", "create", "--source"])
            .arg(source_path)
            .args(["--output", "backup.db"])
            .output()
            .unwrap();
        assert!(result.status.success(), "{result:?}");
        Command::new(cli)
            .current_dir(destination)
            .args([
                "backup",
                "verify",
                "backup.db",
                "--expect-schema",
                &LATEST_SCHEMA_VERSION.to_string(),
            ])
            .output()
            .unwrap()
    })
    .await
    .unwrap();
    assert!(command_result.status.success(), "{command_result:?}");
    revoke(&source, &revoked_after).await;
    ok_json(
        oauth2::post(&source, token, DEMO_PUBLISH, job("after-backup")).await,
        StatusCode::CREATED,
    )
    .await;
    let restore_dir = dir.path().join("restore");
    fs::create_dir(&restore_dir).unwrap();
    let restored_path = restore_dir.join("spool.db");
    fs::copy(backup, &restored_path).unwrap();
    let db = Connection::open(&restored_path).unwrap();
    assert_database_integrity(&db, LATEST_SCHEMA_VERSION);
    assert_eq!(
        db.query_row(
            "SELECT name FROM pragma_index_info('operator_lookup')",
            [],
            |row| row.get::<_, String>(0)
        )
        .unwrap(),
        "subject"
    );
    assert_eq!(
        db.query_row(
            "SELECT count(*) FROM sqlite_schema WHERE type = 'index' AND name IN (
                'messages_by_namespace_id', 'deduplication_by_message'
            )",
            [],
            |row| row.get::<_, i64>(0)
        )
        .unwrap(),
        2
    );
    assert_eq!(
        db.query_row("SELECT count(*) FROM messages", [], |row| row
            .get::<_, i64>(0))
            .unwrap(),
        2
    );
    assert_eq!(db.query_row("SELECT state, attempt_count, lease_owner_application, lease_expires_at_unix_ms FROM deliveries WHERE target_kind='queue'", [],
        |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?, row.get::<_, String>(2)?, row.get::<_, i64>(3)?))).unwrap(),
        ("leased".into(), 1, "worker".into(), lease["lease"]["expiresAtUnixMs"].as_i64().unwrap()));
    drop(db);

    let restored =
        HttpBroker::start_with_policy(&restored_path, None, authorization_policy(config), |_| {})
            .await;
    assert_ne!(
        restored.server.endpoint.port(),
        source.server.endpoint.port()
    );
    for name in ["audit", "mail"] {
        let query = json!({"target":{"kind":"subscription","topic":"work","subscription":name}});
        let page = ok_json(restored.post(RECEIVE, query).await, StatusCode::OK).await;
        assert_eq!(
            page["deliveries"][0]["message"]["messageId"],
            receipt["messageId"]
        );
    }
    let replay = ok_json(
        oauth2::post(&restored, token, DEMO_PUBLISH, job("stable")).await,
        StatusCode::OK,
    )
    .await;
    assert_eq!(replay["outcome"], "existing");
    for field in ["messageId", "deliveryCount", "acceptedAtUnixMs"] {
        assert_eq!(replay[field], original[field]);
    }
    assert_eq!(
        oauth2::post(
            &restored,
            revoked_before["apiKey"].as_str().unwrap(),
            DEMO_PUBLISH,
            job("stable")
        )
        .await
        .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        oauth2::post(
            &restored,
            revoked_after["apiKey"].as_str().unwrap(),
            DEMO_PUBLISH,
            job("stable")
        )
        .await
        .status(),
        StatusCode::OK
    );
    assert_eq!(
        ok_json(
            restored
                .request(Method::GET, "/v1/operations/statistics")
                .send()
                .await
                .unwrap(),
            StatusCode::OK
        )
        .await["status"],
        "disabled"
    );
    assert_eq!(
        restored
            .client
            .get(restored.url("/v1/operations/statistics"))
            .bearer_auth(token)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    let prune = "/v1/namespaces/demo/maintenance/prune";
    let options =
        json!({"completedBeforeUnixMs":0,"afterMessageId":"0","scanLimit":100,"dryRun":true});
    assert_eq!(
        oauth2::post(&restored, token, prune, options.clone())
            .await
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        ok_json(restored.post(prune, options).await, StatusCode::OK).await["deletedMessages"],
        0
    );

    let empty = ok_json(
        oauth2::post(&restored, token, RECEIVE, receive.clone()).await,
        StatusCode::OK,
    )
    .await;
    assert_eq!(empty["deliveries"], json!([]));
    let db = Connection::open(&restored_path).unwrap();
    db.execute("UPDATE deliveries SET available_at_unix_ms=0, lease_expires_at_unix_ms=1 WHERE state='leased'", []).unwrap();
    drop(db);
    let received = ok_json(
        oauth2::post(&restored, token, RECEIVE, receive).await,
        StatusCode::OK,
    )
    .await;
    let recovered = &received["deliveries"][0];
    assert_eq!(recovered["deliveryId"], lease["deliveryId"]);
    assert_eq!(recovered["attemptCount"], 2);
    assert_ne!(recovered["lease"]["token"], lease["lease"]["token"]);
    restored.stop().await;
    source.stop().await;
}
