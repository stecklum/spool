use std::time::Duration;

use bytes::Bytes;
use tokio::time::timeout;

use crate::broker::message::PublishTarget;

use super::super::tests::message;
use super::*;

mod long_poll;
mod operations;

#[test]
fn worker_drains_queued_inserts_on_channel_close() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("spool.db");
    let namespace: EntityName = "veyra".parse().unwrap();
    let target = PublishTarget::Queue("exports".parse().unwrap());
    let payloads: [&[u8]; 2] = [b"first", b"second"];
    let (sender, receiver) = mpsc::channel(STORE_CHANNEL_CAPACITY);

    let responses = payloads.map(|payload| {
        let (response, result) = oneshot::channel();
        let command = MessageStoreCommand::Insert {
            namespace: namespace.clone(),
            message: Box::new(message(target.clone(), Bytes::from_static(payload))),
            response,
        };
        assert!(sender.try_send(QueuedCommand::new(command)).is_ok());
        result
    });
    drop(sender);
    assert!(receiver.is_closed());
    assert_eq!(receiver.len(), payloads.len());

    let worker_path = path.clone();
    let worker_namespace = namespace.clone();
    let worker = MessageStoreWorker {
        thread: thread::spawn(move || {
            let mut store = SqliteMessageStore::open(&worker_path).unwrap();
            store.create_namespace(&worker_namespace).unwrap();
            run_commands(store, receiver, &Waiters::default());
        }),
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let shutdown =
        runtime.block_on(async { timeout(Duration::from_secs(10), worker.join()).await });
    runtime.shutdown_timeout(Duration::from_secs(1));
    shutdown
        .expect("storage worker shutdown timed out")
        .unwrap();

    let store = SqliteMessageStore::open(&path).unwrap();
    for (mut response, payload) in responses.into_iter().zip(payloads) {
        let inserted = response
            .try_recv()
            .expect("queued insert must reply before the worker exits")
            .unwrap();
        let reloaded = store
            .get_message(&namespace, inserted.id())
            .unwrap()
            .unwrap();
        assert_eq!(reloaded.message().payload().as_ref(), payload);
    }
}

#[test]
fn abandoned_receive_response_is_recovered_after_restart() {
    use rusqlite::{Connection, TransactionBehavior, params};

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("spool.db");
    let namespace: EntityName = "veyra".parse().unwrap();
    let queue: EntityName = "exports".parse().unwrap();
    let target = PublishTarget::Queue(queue.clone());
    let delivery_target = DeliveryTarget::Queue(queue);
    let original = message(target.clone(), Bytes::from_static(b"work"));
    let deadline = Duration::from_secs(10);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let (message_id, shutdown) = runtime.block_on(async {
        let (handle, worker) = timeout(deadline, start_message_store(path.clone()))
            .await
            .unwrap()
            .unwrap();
        let message_id = timeout(deadline, async {
            handle.create_namespace(namespace.clone()).await.unwrap();
            handle
                .create_entity(EntityKey::new(namespace.clone(), target))
                .await
                .unwrap();
            let PublishOutcome::Created(receipt) = handle
                .publish(namespace.clone(), original.clone())
                .await
                .unwrap()
            else {
                panic!("expected a new publication");
            };

            // Hold the write lock until the queued command's response receiver is gone.
            let mut connection = Connection::open(&path).unwrap();
            let gate = connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .unwrap();
            let (response, result) = oneshot::channel();
            let command = ReceiveBatchRequest {
                transport: Transport::Http,
                access: ConsumerAccess::Trusted,
                namespace: namespace.clone(),
                target: delivery_target.clone(),
                limit: 1,
                guard: None,
            }
            .command(response);
            assert!(handle.sender.try_send(QueuedCommand::new(command)).is_ok());
            drop(result);
            gate.rollback().unwrap();
            receipt.message_id()
        })
        .await
        .expect("publish or receive command timed out");
        drop(handle);
        (message_id, timeout(deadline, worker.join()).await)
    });
    runtime.shutdown_timeout(Duration::from_secs(1));
    shutdown
        .expect("storage worker shutdown timed out")
        .unwrap();

    let mut store = SqliteMessageStore::open(&path).unwrap();
    let (id, state, attempt_count, token, expires_at) = store
        .connection
        .query_row(
            "SELECT id, state, attempt_count, lease_token, lease_expires_at_unix_ms
         FROM deliveries WHERE message_id = ?1",
            [super::super::message_id_to_sql(message_id).unwrap()],
            |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, Vec<u8>>(3)?,
                    row.get::<_, i64>(4)?,
                ))
            },
        )
        .unwrap();
    assert_eq!(state, "leased");
    assert_eq!(attempt_count, 1);
    assert_eq!(token.len(), 16);
    assert!(expires_at > 1);

    // Move this persisted lease into the past without waiting for the lease duration.
    assert_eq!(store.connection.execute(
        "UPDATE deliveries SET available_at_unix_ms = 0, lease_expires_at_unix_ms = 1 WHERE id = ?1",
        [id],
    ).unwrap(), 1);
    let recovered = store
        .receive(&namespace, &delivery_target)
        .unwrap()
        .unwrap();
    assert_eq!(recovered.id().as_u64(), u64::try_from(id).unwrap());
    assert_eq!(recovered.message().id(), message_id);
    assert!(recovered.message().message() == &original);
    assert_eq!(recovered.attempt_count().get(), 2);
    assert!(recovered.lease().token().as_bytes().as_slice() != token.as_slice());
    store
        .complete(
            &ConsumerAccess::Trusted,
            &LeaseSettlement::new(namespace.clone(), recovered.id(), recovered.lease().token()),
        )
        .unwrap();
    let completed: (String, i64, bool) = store
        .connection
        .query_row(
            "SELECT state, attempt_count, lease_token IS NULL AND lease_expires_at_unix_ms IS NULL
         FROM deliveries WHERE id = ?1 AND namespace = ?2",
            params![id, namespace.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(completed, ("completed".into(), 2, true));
}
