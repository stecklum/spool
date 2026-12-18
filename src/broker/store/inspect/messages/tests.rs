use super::*;
use crate::broker::message::PublishTarget;
use crate::broker::scope::messages::MessageQuery;
use crate::broker::store::SqliteMessageStore;
use serde_json::{Value, json};

fn database() -> (tempfile::TempDir, Connection) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("broker.db");
    SqliteMessageStore::open(&path).unwrap();
    let db = Connection::open(&path).unwrap();
    db.execute_batch(
        "INSERT INTO namespaces VALUES ('demo');
         INSERT INTO queues VALUES ('demo','jobs');
         INSERT INTO topics VALUES ('demo','events');
         INSERT INTO subscriptions VALUES ('demo','events','audit');",
    )
    .unwrap();
    (dir, db)
}

fn list(db: &mut Connection, fields: Value) -> Value {
    let query: MessageQuery = serde_json::from_value(fields).unwrap();
    json!(messages(db, query.validate().unwrap(), None).unwrap())
}

#[test]
fn ordering_blocked_matches_list_detail_and_scoped_counts() {
    assert_blocked_view(
        PublishTarget::Queue("jobs".parse().unwrap()),
        json!({"namespace":"demo","kind":"queue","name":"jobs"}),
    );
    assert_blocked_view(
        PublishTarget::Topic("events".parse().unwrap()),
        json!({"namespace":"demo","kind":"subscription","name":"events","subscription":"audit"}),
    );
}

fn assert_blocked_view(target: PublishTarget, scope: Value) {
    use crate::broker::store::{projection::scope_counts, tests::message_with_key};

    let (dir, mut db) = database();
    db.execute(
        "INSERT INTO subscription_filters VALUES ('demo','events','audit',0,'*')",
        [],
    )
    .unwrap();
    let mut store = SqliteMessageStore::open(&dir.path().join("broker.db")).unwrap();
    let namespace = "demo".parse().unwrap();
    let job = message_with_key(target, bytes::Bytes::from_static(b"job"), None)
        .with_ordering_key("order:42".into())
        .unwrap();
    store.publish(&namespace, job.clone()).unwrap();
    store.publish(&namespace, job.clone()).unwrap();
    store
        .publish(&namespace, job.with_schedule(now_ms() + 60_000))
        .unwrap();

    let totals = json!(
        scope_counts(
            &db,
            now_ms(),
            &serde_json::from_value(scope.clone()).unwrap()
        )
        .unwrap()
    );
    assert_eq!(totals["available"], 3);
    assert_eq!(totals["ready"], 1);
    assert_eq!(totals["orderingBlocked"], 1);
    assert_eq!(totals["scheduled"], 1);
    for (state, id) in [
        ("ready", "1"),
        ("ordering_blocked", "2"),
        ("scheduled", "3"),
    ] {
        let mut query = scope.clone();
        query["state"] = json!(state);
        let results = list(&mut db, query);
        let rows = results["items"].as_array().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["messageId"], id);
        assert_eq!(rows[0]["state"], "available");
        assert_eq!(rows[0]["status"], state);
        assert_eq!(
            rows[0]["availableAtMs"].is_null(),
            state == "ordering_blocked"
        );
    }
    let detail = json!(message(&mut db, 2, false, i64::MAX, None).unwrap().unwrap());
    assert_eq!(detail["orderingKey"], "order:42");
    assert_eq!(detail["deliveries"][0]["status"], "ordering_blocked");
    assert!(detail["deliveries"][0]["availableAtMs"].is_null());
    if scope["kind"] == "subscription" {
        let topic =
            json!({"namespace":"demo","kind":"topic","name":"events","state":"ordering_blocked"});
        let matches = list(&mut db, topic);
        assert_eq!(matches["items"].as_array().unwrap().len(), 1);
        assert_eq!(matches["items"][0]["messageId"], "2");
    }
}

#[test]
fn scheduled_topic_filter_and_ttl_follow_subscription_clock() {
    let (_dir, mut db) = database();
    let now = now_ms();
    // The original schedule has passed, but the subscription still has a minute to wait.
    db.execute(
        "INSERT INTO messages
        (namespace,target_kind,target_name,subject,content_type,payload,headers_json,
         accepted_at_unix_ms,scheduled_at_unix_ms,ttl_ms,acceptance_expires_at_unix_ms)
        VALUES ('demo','topic','events','job','text/plain',X'00','[]',?1-180000,?1-60000,2000,?1-178000)",
        [now]).unwrap();
    db.execute(
        "INSERT INTO deliveries
        (namespace,message_id,target_kind,target_name,subscription_name,available_at_unix_ms,message_expires_at_unix_ms)
        VALUES ('demo',1,'topic','events','audit',?1-60000,?1-58000)",
        [now],
    ).unwrap();
    db.execute(
        "INSERT INTO delivery_pause_periods
        (namespace,target_kind,target_name,subscription_name,started_at_ms,prior_paused_ms)
        VALUES ('demo','topic','events','audit',?1-120000,0)",
        [now],
    )
    .unwrap();

    let topic = json!({"namespace":"demo","kind":"topic","name":"events","state":"scheduled"});
    let sub = json!({
        "namespace":"demo", "kind":"subscription", "name":"events",
        "subscription":"audit", "state":"scheduled"
    });
    assert_eq!(list(&mut db, topic.clone())["items"][0]["messageId"], "1");
    let paused = &list(&mut db, sub.clone())["items"][0];
    assert_eq!(paused["availableInMs"], 60_000);
    assert_eq!(paused["ttlRemainingMs"], 2_000);
    let detail = json!(message(&mut db, 1, false, i64::MAX, None).unwrap().unwrap());
    assert_eq!(detail["deliveries"][0]["ttlRemainingMs"], 2_000);

    db.execute("UPDATE delivery_pause_periods SET resumed_at_ms=?1", [now])
        .unwrap();
    assert_eq!(list(&mut db, topic.clone())["items"][0]["messageId"], "1");
    let resumed = &list(&mut db, sub)["items"][0];
    assert_eq!(resumed["availableAtMs"], now + 60_000);
    assert_eq!(resumed["expiresAtMs"], now + 62_000);
    db.execute(
        "UPDATE delivery_pause_periods SET resumed_at_ms=?1",
        [now - 70_000],
    )
    .unwrap();
    assert_eq!(list(&mut db, topic)["items"], json!([]));
}

#[test]
fn history_refresh_projects_the_current_status_without_reserving() {
    let (_dir, mut db) = database();
    db.execute_batch(
        "INSERT INTO messages
         (namespace,target_kind,target_name,subject,content_type,payload,headers_json,accepted_at_unix_ms)
         VALUES ('demo','queue','jobs','job','text/plain',X'00','[]',1);
         INSERT INTO deliveries (namespace,message_id,target_kind,target_name,attempt_count,available_at_unix_ms)
         VALUES ('demo',1,'queue','jobs',1,1);",
    ).unwrap();
    assert!(delivery_history(&mut db, "other", 1).unwrap().is_none());
    for (available, status) in [(now_ms() + 60_000, "delayed"), (1, "ready")] {
        db.execute(
            "UPDATE deliveries SET available_at_unix_ms=?1 WHERE id=1",
            [available],
        )
        .unwrap();
        let row = json!(delivery_history(&mut db, "demo", 1).unwrap().unwrap());
        assert_eq!(row["status"], status);
        assert_eq!(row["history"]["state"], "available");
        assert_eq!(row["history"]["attemptCount"], 1);
    }
}

#[test]
fn ready_since_starts_at_resume_and_preserves_later_availability() {
    let (_dir, mut db) = database();
    db.execute_batch(
        "INSERT INTO delivery_pause_periods
        (namespace,target_kind,target_name,started_at_ms,resumed_at_ms,prior_paused_ms)
        VALUES ('demo','queue','jobs',2000,10000,0);
        INSERT INTO messages
        (namespace,target_kind,target_name,subject,content_type,payload,headers_json,accepted_at_unix_ms)
        VALUES ('demo','queue','jobs','job','text/plain',X'00','[]',1000);
        INSERT INTO deliveries (namespace,message_id,target_kind,target_name,available_at_unix_ms)
        VALUES ('demo',1,'queue','jobs',1000);").unwrap();
    let ready = json!({"namespace":"demo","kind":"queue","name":"jobs","state":"ready"});
    let item = &list(&mut db, ready.clone())["items"][0];
    assert_eq!(item["availableAtMs"], 10_000);
    assert!(item["ttlRemainingMs"].is_null());
    let detail = json!(message(&mut db, 1, false, i64::MAX, None).unwrap().unwrap());
    assert_eq!(detail["deliveries"][0]["availableAtMs"], 10_000);
    db.execute(
        "UPDATE deliveries SET available_at_unix_ms=3000,attempt_count=1",
        [],
    )
    .unwrap();
    assert_eq!(list(&mut db, ready)["items"][0]["availableAtMs"], 11_000);
}

#[test]
fn scheduled_listing_skips_completed_history() {
    let (_dir, mut db) = database();
    db.execute_batch(
        "WITH RECURSIVE seq(id) AS (
          SELECT 1 UNION ALL SELECT id+1 FROM seq WHERE id<2000
        ) INSERT INTO messages
        (id,namespace,target_kind,target_name,subject,content_type,payload,headers_json,accepted_at_unix_ms)
        SELECT id,'demo','queue','jobs','job','text/plain',X'00','[]',1000 FROM seq;
        INSERT INTO deliveries (namespace,message_id,target_kind,target_name,available_at_unix_ms,
                                state,attempt_count,completed_at_unix_ms)
        SELECT 'demo',id,'queue','jobs',1000,'completed',1,1100 FROM messages;").unwrap();
    db.execute(
        "INSERT INTO messages
        (namespace,target_kind,target_name,subject,content_type,payload,headers_json,accepted_at_unix_ms,scheduled_at_unix_ms)
        VALUES ('demo','queue','jobs','later','text/plain',X'00','[]',?1,?1+60000)",
        [now_ms()],
    ).unwrap();
    db.execute(
        "INSERT INTO deliveries (namespace,message_id,target_kind,target_name,available_at_unix_ms)
        SELECT namespace,id,target_kind,target_name,scheduled_at_unix_ms FROM messages WHERE subject='later'",
        [],
    ).unwrap();
    // Allow ample headroom for the indexed lookup, but interrupt a scan of the history.
    db.progress_handler(10_000, Some(|| true)).unwrap();
    let result = list(
        &mut db,
        json!({"namespace":"demo","kind":"queue","name":"jobs","state":"scheduled"}),
    );
    assert_eq!(result["items"][0]["subject"], "later");
}

#[test]
fn expired_leases_overlap_ttl_in_counts_and_filters_but_have_one_display_status() {
    let (_dir, mut db) = database();
    db.execute_batch(
        "INSERT INTO messages
         (namespace,target_kind,target_name,subject,content_type,payload,headers_json,
          accepted_at_unix_ms,ttl_ms,acceptance_expires_at_unix_ms)
         VALUES ('demo','queue','jobs','job','text/plain',X'00','[]',1,1000,1001);
         INSERT INTO deliveries (namespace,message_id,target_kind,target_name,state,attempt_count,
            available_at_unix_ms,message_expires_at_unix_ms,lease_token,lease_expires_at_unix_ms)
         VALUES ('demo',1,'queue','jobs','leased',1,1,1001,zeroblob(16),1001);",
    )
    .unwrap();
    let queue = json!({"namespace":"demo","kind":"queue","name":"jobs"});
    for scope in [queue.clone(), json!({"namespace":"demo"}), json!({})] {
        let totals = json!(
            crate::broker::store::projection::scope_counts(
                &db,
                now_ms(),
                &serde_json::from_value(scope).unwrap()
            )
            .unwrap()
        );
        assert_eq!(totals["expiredLeases"], 1);
        assert_eq!(totals["ttlDue"], 1);
        assert_eq!(totals["pending"], 1);
    }
    for filter in ["expired_lease", "ttl_due"] {
        let mut query = queue.clone();
        query["state"] = json!(filter);
        let found = list(&mut db, query);
        assert_eq!(found["items"][0]["status"], "ttl_due");
    }
}
