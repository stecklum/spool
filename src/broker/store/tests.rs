use std::time::Instant;

use bytes::Bytes;
use tokio::time::timeout;

use super::actor::start_message_store;
use super::*;

pub(super) fn message(target: PublishTarget, payload: Bytes) -> NewMessage {
    let headers =
        MessageHeaders::try_from_entries(vec![("source".into(), "veyra-api".into())]).unwrap();
    let metadata = MessageMetadata::try_new(
        headers,
        Some("request-42".into()),
        Some("work-check-123".into()),
    )
    .unwrap();

    NewMessage::try_new(
        target,
        "work.check_requested".parse().unwrap(),
        "application/octet-stream".parse().unwrap(),
        payload,
        metadata,
    )
    .unwrap()
}

#[test]
fn store_initializes_wal_and_schema_version() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("spool.db");

    let store = SqliteMessageStore::open(&path).unwrap();
    let connection = &store.connection;
    let journal_mode: String = connection.pragma_query_one(None, "journal_mode").unwrap();
    assert_eq!(journal_mode, "wal");
    for (setting, expected) in [
        ("synchronous", 2_i64),
        ("foreign_keys", 1),
        ("busy_timeout", 5000),
        ("user_version", 1),
    ] {
        let actual: i64 = connection.pragma_query_one(None, setting).unwrap();
        assert_eq!(actual, expected, "{setting}");
    }
    let table_exists: bool = connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'messages')",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!(table_exists);
    drop(store);

    let store = SqliteMessageStore::open(&path).unwrap();
    let version: i64 = store
        .connection
        .pragma_query_one(None, "user_version")
        .unwrap();
    assert_eq!(version, 1);
    store
        .connection
        .pragma_update(None, "user_version", 99)
        .unwrap();
    drop(store);

    assert!(matches!(
        SqliteMessageStore::open(&path),
        Err(StoreError::UnsupportedSchemaVersion { version: 99 })
    ));
    let connection = Connection::open(&path).unwrap();
    let version: i64 = connection.pragma_query_one(None, "user_version").unwrap();
    assert_eq!(version, 99);
    let messages: i64 = connection
        .query_row("SELECT count(*) FROM messages", [], |row| row.get(0))
        .unwrap();
    assert_eq!(messages, 0);
}

#[test]
fn stored_message_survives_database_reopen() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("spool.db");
    let namespace = "veyra".parse().unwrap();
    let other_namespace = "quantabudget".parse().unwrap();
    let mut previous_id = 0;

    for target in [
        PublishTarget::Topic("work".parse().unwrap()),
        PublishTarget::Queue("exports".parse().unwrap()),
    ] {
        let expected = message(target, Bytes::from_static(&[0x00, 0xff, 0x80, 0x10]));
        let mut store = SqliteMessageStore::open(&path).unwrap();
        let inserted = store.insert_message(&namespace, expected.clone()).unwrap();
        let id = inserted.id();
        assert!(id.as_u64() > previous_id);
        previous_id = id.as_u64();
        let accepted_at = inserted.accepted_at();
        let sql_id = i64::try_from(id.as_u64()).unwrap();
        let persisted_headers: String = store
            .connection
            .query_row(
                "SELECT headers_json FROM messages WHERE id = ?1",
                [sql_id],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(persisted_headers, r#"[["source","veyra-api"]]"#);
        drop(store);

        let store = SqliteMessageStore::open(&path).unwrap();
        let loaded = store.get_message(&namespace, id).unwrap().unwrap();
        assert_eq!(loaded.id(), id);
        assert_eq!(loaded.accepted_at(), accepted_at);
        assert!(loaded.message() == &expected);
        assert!(store.get_message(&other_namespace, id).unwrap().is_none());
    }
}

#[test]
fn store_rejects_invalid_persisted_message_data() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("spool.db");
    let namespace = "veyra".parse().unwrap();
    let message = message(PublishTarget::Topic("work".parse().unwrap()), Bytes::new());
    let mut store = SqliteMessageStore::open(&path).unwrap();
    let stored = store.insert_message(&namespace, message).unwrap();
    let id = stored.id();
    let sql_id = i64::try_from(id.as_u64()).unwrap();

    store
        .connection
        .execute(
            "UPDATE messages SET subject = 'work..invalid' WHERE id = ?1",
            [sql_id],
        )
        .unwrap();
    let Err(error) = store.get_message(&namespace, id) else {
        panic!("an invalid persisted subject must fail reconstruction");
    };
    assert!(matches!(
        error,
        StoreError::InvalidStoredData {
            field: "subject",
            source: Some(MessageError::InvalidSubject),
        }
    ));
    assert_eq!(error.to_string(), "invalid stored message data: subject");

    let duplicate_headers = r#"[["source","first"],["source","second"]]"#;
    store
        .connection
        .execute(
            "UPDATE messages SET subject = 'work.check_requested', headers_json = ?1 WHERE id = ?2",
            rusqlite::params![duplicate_headers, sql_id],
        )
        .unwrap();
    assert!(matches!(
        store.get_message(&namespace, id),
        Err(StoreError::InvalidStoredData {
            field: "headers_json",
            source: Some(MessageError::DuplicateHeader),
        })
    ));

    store
        .connection
        .execute(
            "UPDATE messages SET headers_json = ?1 WHERE id = ?2",
            rusqlite::params![r#"{"source":"veyra-api"}"#, sql_id],
        )
        .unwrap();
    assert!(matches!(
        store.get_message(&namespace, id),
        Err(StoreError::InvalidStoredData {
            field: "headers_json",
            source: None,
        })
    ));

    store.connection.execute("DROP TABLE messages", []).unwrap();
    let Err(error) = store.get_message(&namespace, id) else {
        panic!("reading from a missing messages table must fail");
    };
    assert!(matches!(&error, StoreError::Read(_)));
    assert!(
        error
            .to_string()
            .starts_with("failed to read message from SQLite:")
    );
    assert!(
        std::error::Error::source(&error)
            .unwrap()
            .is::<rusqlite::Error>()
    );
}

#[test]
fn message_store_actor_handles_concurrent_commands_and_shuts_down() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let shutdown = runtime.block_on(async {
        let deadline = Duration::from_secs(10);
        let directory = tempfile::tempdir().unwrap();
        let invalid_path = directory.path().join("missing").join("spool.db");
        let Err(error) = timeout(deadline, start_message_store(invalid_path.clone()))
            .await
            .expect("startup failure timed out")
        else {
            panic!("startup without a parent directory must fail");
        };
        assert!(matches!(&error, StoreError::Open { path, .. } if path == &invalid_path));
        assert!(
            error
                .to_string()
                .contains(&invalid_path.display().to_string())
        );
        assert!(
            std::error::Error::source(&error)
                .unwrap()
                .is::<rusqlite::Error>()
        );

        let (handle, worker) = timeout(
            deadline,
            start_message_store(directory.path().join("spool.db")),
        )
        .await
        .expect("startup timed out")
        .unwrap();
        let namespace: EntityName = "veyra".parse().unwrap();
        let topic = message(
            PublishTarget::Topic("work".parse().unwrap()),
            Bytes::from_static(b"topic"),
        );
        let queue = message(
            PublishTarget::Queue("exports".parse().unwrap()),
            Bytes::from_static(b"queue"),
        );

        let topic_handle = handle.clone();
        let topic_namespace = namespace.clone();
        let topic_task =
            tokio::spawn(async move { topic_handle.insert_message(topic_namespace, topic).await });
        let queue_handle = handle.clone();
        let queue_namespace = namespace.clone();
        let queue_task =
            tokio::spawn(async move { queue_handle.insert_message(queue_namespace, queue).await });
        let (topic, queue) = timeout(deadline, async { tokio::join!(topic_task, queue_task) })
            .await
            .expect("concurrent inserts timed out");
        let topic = topic.unwrap().unwrap();
        let queue = queue.unwrap().unwrap();
        assert_ne!(topic.id(), queue.id());
        let topic_id = topic.id();

        for inserted in [topic, queue] {
            let loaded = timeout(
                deadline,
                handle.get_message(namespace.clone(), inserted.id()),
            )
            .await
            .expect("message lookup timed out")
            .unwrap()
            .unwrap();
            assert_eq!(loaded.id(), inserted.id());
            assert!(loaded.message() == inserted.message());
        }
        let missing = timeout(
            deadline,
            handle.get_message("quantabudget".parse().unwrap(), topic_id),
        )
        .await
        .expect("namespace lookup timed out")
        .unwrap();
        assert!(missing.is_none());

        drop(handle);
        timeout(deadline, worker.join()).await
    });
    // A timed-out join can leave a blocking task running until the worker exits.
    runtime.shutdown_timeout(Duration::from_secs(1));
    shutdown
        .expect("storage worker shutdown timed out")
        .unwrap();
}

#[test]
#[ignore = "manual SQLite performance baseline"]
fn benchmark_single_message_commits() {
    const WARMUP_MESSAGES: usize = 100;
    const MEASURED_MESSAGES: usize = 5_000;
    const PAYLOAD_BYTES: usize = 1_024;

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("spool.db");
    let mut store = SqliteMessageStore::open(&path).unwrap();
    let namespace = "veyra".parse().unwrap();
    let message = message(
        PublishTarget::Queue("exports".parse().unwrap()),
        Bytes::from(vec![0_u8; PAYLOAD_BYTES]),
    );

    for _ in 0..WARMUP_MESSAGES {
        store.insert_message(&namespace, message.clone()).unwrap();
    }

    let mut latencies = Vec::with_capacity(MEASURED_MESSAGES);
    let started = Instant::now();
    for _ in 0..MEASURED_MESSAGES {
        let message = message.clone();
        let insert_started = Instant::now();
        store.insert_message(&namespace, message).unwrap();
        latencies.push(insert_started.elapsed());
    }
    let elapsed = started.elapsed();
    let messages_per_second = MEASURED_MESSAGES as f64 / elapsed.as_secs_f64();

    latencies.sort_unstable();
    let percentile = |rank: usize| latencies[(latencies.len() * rank).div_ceil(100) - 1];
    let mode: String = store
        .connection
        .pragma_query_one(None, "journal_mode")
        .unwrap();
    let synchronous: i64 = store
        .connection
        .pragma_query_one(None, "synchronous")
        .unwrap();
    assert_eq!(mode, "wal");
    assert_eq!(synchronous, 2);

    println!("SQLite storage benchmark");
    println!("SQLite version: {}", rusqlite::version());
    println!("Database:       {}", path.display());
    println!("Journal mode:   WAL");
    println!("Synchronous:    FULL");
    println!("Payload size:   {PAYLOAD_BYTES} bytes");
    println!("Warm-up:        {WARMUP_MESSAGES} messages");
    println!("Measured:       {MEASURED_MESSAGES} messages");
    println!("Batch size:     1 message");
    println!("Elapsed:        {elapsed:.3?}");
    println!("Messages/sec:   {messages_per_second:.2}");
    println!("P50:            {:.3?}", percentile(50));
    println!("P95:            {:.3?}", percentile(95));
    println!("P99:            {:.3?}", percentile(99));
    println!("Max:            {:.3?}", latencies.last().unwrap());
}
