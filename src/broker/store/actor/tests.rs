use std::time::Duration;

use bytes::Bytes;
use tokio::time::timeout;

use crate::broker::message::PublishTarget;

use super::super::tests::message;
use super::*;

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
        assert!(sender.try_send(command).is_ok());
        result
    });
    drop(sender);
    assert!(receiver.is_closed());
    assert_eq!(receiver.len(), payloads.len());

    let worker_path = path.clone();
    let worker = MessageStoreWorker {
        thread: thread::spawn(move || {
            let store = SqliteMessageStore::open(&worker_path).unwrap();
            run_commands(store, receiver);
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
