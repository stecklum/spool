use std::sync::Mutex;

use super::*;

const MAX_GROUP_SIZE: usize = 16;
const MAX_GROUP_PAYLOAD: usize = 1024 * 1024;

pub(super) type GroupHistogram = Arc<Mutex<[usize; MAX_GROUP_SIZE + 1]>>;

fn run_grouped_commands(
    mut store: SqliteMessageStore,
    mut receiver: mpsc::Receiver<QueuedCommand>,
    availability: &Waiters,
    histogram: &GroupHistogram,
) {
    let mut pending = None;
    while let Some(command) = pending.take().or_else(|| receiver.blocking_recv()) {
        if command.access_guard.is_some() {
            run_queued(&mut store, availability, command);
            continue;
        }
        let MessageStoreCommand::Publish(first) = command.command else {
            run_queued(&mut store, availability, command);
            continue;
        };

        let mut enqueue_times = vec![command.queued_at];
        let mut payload = first.message.payload().len();
        let mut group = Vec::with_capacity(MAX_GROUP_SIZE);
        group.push(first);
        while group.len() < MAX_GROUP_SIZE {
            match receiver.try_recv() {
                Ok(QueuedCommand {
                    command: MessageStoreCommand::Publish(publish),
                    queued_at,
                    access_guard: None,
                    ..
                }) if payload + publish.message.payload().len() <= MAX_GROUP_PAYLOAD => {
                    enqueue_times.push(queued_at);
                    payload += publish.message.payload().len();
                    group.push(publish);
                }
                Ok(command) => {
                    pending = Some(command);
                    break;
                }
                Err(_) => break,
            }
        }
        histogram.lock().unwrap()[group.len()] += 1;
        let started = std::time::Instant::now();
        publish_group(&mut store, availability, group);
        let elapsed = started.elapsed().as_secs_f64();
        let attributes = [opentelemetry::KeyValue::new("operation", "publish_group")];
        for queued_at in enqueue_times {
            store
                .metrics
                .queue_wait
                .record(started.duration_since(queued_at).as_secs_f64(), &attributes);
            store.metrics.command_duration.record(elapsed, &attributes);
        }
    }
}

fn publish_group(
    store: &mut SqliteMessageStore,
    availability: &Waiters,
    group: Vec<PublishCommand>,
) {
    let requests = group
        .iter()
        .map(|publish| (&publish.namespace, publish.message.as_ref()));
    match store.publish_group(requests) {
        Ok(outcomes) => {
            for (publish, outcome) in group.into_iter().zip(outcomes) {
                if matches!(&outcome, Ok(PublishOutcome::Created(_))) {
                    availability
                        .notify_publish(&publish.namespace, publish.message.target().clone());
                }
                let _ = publish.response.send(outcome);
            }
        }
        Err(error) => {
            let error = Arc::new(error);
            for publish in group {
                let _ = publish
                    .response
                    .send(Err(StoreError::PublishGroup(error.clone())));
            }
        }
    }
}

#[tokio::test]
async fn actor_group_commit_preserves_command_order() {
    use super::super::tests::message_with_key;

    fn counts(connection: &rusqlite::Connection) -> [i64; 5] {
        connection
            .query_row(
                "SELECT (SELECT count(*) FROM messages),
                        count(*) FILTER (WHERE state = 'available'),
                        count(*) FILTER (WHERE state = 'leased'),
                        count(*) FILTER (WHERE state = 'completed'),
                        count(*) FILTER (WHERE state = 'dead_lettered')
                 FROM deliveries",
                [],
                |row| {
                    Ok([
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                    ])
                },
            )
            .unwrap()
    }

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("spool.db");
    let mut store = SqliteMessageStore::open(&path).unwrap();
    let namespace: EntityName = "demo".parse().unwrap();
    let target = crate::broker::message::PublishTarget::Queue("jobs".parse().unwrap());
    let message = |size| message_with_key(target.clone(), vec![0; size].into(), None);
    store.create_namespace(&namespace).unwrap();
    store
        .create_entity(&EntityKey::new(namespace.clone(), target.clone()))
        .unwrap();

    let (sender, receiver) = mpsc::channel(STORE_CHANNEL_CAPACITY);
    let submit = |size| {
        let (response, result) = oneshot::channel();
        assert!(
            sender
                .try_send(QueuedCommand::new(MessageStoreCommand::Publish(
                    PublishCommand {
                        namespace: namespace.clone(),
                        message: Box::new(message(size)),
                        response,
                    }
                )))
                .is_ok()
        );
        result
    };
    drop(submit(1));
    let mut results = vec![submit(1), submit(1)];
    let (response, received) = oneshot::channel();
    assert!(
        sender
            .try_send(QueuedCommand::new(
                ReceiveBatchRequest {
                    transport: Transport::Http,
                    access: ConsumerAccess::Trusted,
                    namespace: namespace.clone(),
                    target: DeliveryTarget::Queue("jobs".parse().unwrap()),
                    limit: 100,
                    guard: None,
                }
                .command(response)
            ))
            .is_ok()
    );
    for _ in 0..17 {
        results.push(submit(1));
    }
    let (response, barrier) = oneshot::channel();
    assert!(
        sender
            .try_send(QueuedCommand::new(MessageStoreCommand::EntityExists {
                key: EntityKey::new(namespace.clone(), target.clone()),
                response,
            }))
            .is_ok()
    );
    for _ in 0..5 {
        results.push(submit(MAX_GROUP_PAYLOAD / 4));
    }
    drop(sender);

    let availability = Arc::new(Waiters::default());
    let listener = availability.listen(&namespace, &DeliveryTarget::Queue("jobs".parse().unwrap()));
    let stats = GroupHistogram::default();
    let mut wake = std::pin::pin!(listener.notified());
    assert!(!wake.as_mut().enable());
    let (signal, histogram) = (availability.clone(), stats.clone());
    let worker = tokio::task::spawn_blocking(move || {
        run_grouped_commands(store, receiver, &signal, &histogram)
    });

    tokio::time::timeout(Duration::from_secs(5), wake)
        .await
        .unwrap();
    let observer = rusqlite::Connection::open(&path).unwrap();
    assert!(counts(&observer)[0] >= 3);
    drop(observer);
    let received = received.await.unwrap().unwrap();
    assert_eq!(received.deliveries.len(), 3);
    assert!(barrier.await.unwrap().unwrap());
    for result in results {
        assert!(matches!(
            result.await.unwrap(),
            Ok(PublishOutcome::Created(_))
        ));
    }
    worker.await.unwrap();
    let groups = *stats.lock().unwrap();
    assert_eq!(groups.iter().sum::<usize>(), 5);
    for (size, expected) in [(1, 2), (3, 1), (4, 1), (16, 1)] {
        assert_eq!(groups[size], expected);
    }
    assert_eq!(
        counts(&rusqlite::Connection::open(&path).unwrap()),
        [25, 22, 3, 0, 0]
    );

    // An inner savepoint release and a later failure must produce neither a receipt nor a wakeup.
    let mut store = SqliteMessageStore::open(&path).unwrap();
    store
        .connection
        .execute_batch(
            "CREATE TEMP TRIGGER fail_group BEFORE INSERT ON messages
         WHEN length(NEW.payload)=9 BEGIN SELECT RAISE(ABORT, 'test failure'); END;",
        )
        .unwrap();
    let (group, replies): (Vec<_>, Vec<_>) = [2, 9]
        .into_iter()
        .map(|size| {
            let (response, result) = oneshot::channel();
            (
                PublishCommand {
                    namespace: namespace.clone(),
                    message: Box::new(message(size)),
                    response,
                },
                result,
            )
        })
        .unzip();
    let mut wake = std::pin::pin!(listener.notified());
    assert!(!wake.as_mut().enable());
    publish_group(&mut store, &availability, group);
    assert!(!wake.as_mut().enable());
    for reply in replies {
        assert!(
            matches!(reply.await.unwrap(), Err(StoreError::PublishGroup(error))
            if matches!(error.as_ref(), StoreError::Insert(_)))
        );
    }
    assert_eq!(counts(&store.connection), [25, 22, 3, 0, 0]);

    let deduplicated =
        message_with_key(target, bytes::Bytes::from_static(b"stable"), Some("stable"));
    let PublishOutcome::Created(receipt) = store.publish(&namespace, deduplicated.clone()).unwrap()
    else {
        panic!("expected a new message");
    };
    let (response, result) = oneshot::channel();
    publish_group(
        &mut store,
        &availability,
        vec![PublishCommand {
            namespace,
            message: Box::new(deduplicated),
            response,
        }],
    );
    assert!(!wake.as_mut().enable());
    assert_eq!(
        result.await.unwrap().unwrap(),
        PublishOutcome::Existing(receipt)
    );
}

pub(in crate::broker::store) fn run_crash_group(
    store: SqliteMessageStore,
    namespace: &EntityName,
    messages: Vec<NewMessage>,
) {
    use crate::broker::crash_support::before_ready;

    let (sender, receiver) = mpsc::channel(STORE_CHANNEL_CAPACITY);
    let size = messages.len();
    let responses = messages
        .into_iter()
        .map(|message| {
            let (response, result) = oneshot::channel();
            assert!(
                sender
                    .try_send(QueuedCommand::new(MessageStoreCommand::Publish(
                        PublishCommand {
                            namespace: namespace.clone(),
                            message: Box::new(message),
                            response,
                        }
                    )))
                    .is_ok()
            );
            result
        })
        .collect::<Vec<_>>();
    drop(sender);
    let histogram = GroupHistogram::default();
    let observed = histogram.clone();
    before_ready(move || {
        let groups = observed.lock().unwrap();
        assert_eq!(groups[size], 1);
        assert_eq!(groups.iter().sum::<usize>(), 1);
        for mut response in responses {
            assert!(
                matches!(
                    response.try_recv(),
                    Err(oneshot::error::TryRecvError::Empty)
                ),
                "publish response was delivered before the crash point"
            );
        }
    });
    run_grouped_commands(store, receiver, &Waiters::default(), &histogram);
}
