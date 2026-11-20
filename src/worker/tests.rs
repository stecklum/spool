use super::*;

use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use axum::{Router, extract::State, routing::post};
use futures_util::StreamExt;
use opentelemetry::global;
use reqwest::StatusCode;
use tokio::{
    sync::{Semaphore, TryAcquireError, mpsc},
    task::JoinSet,
    time::timeout,
};
use tokio_util::time::DelayQueue;
use tracing_opentelemetry::OpenTelemetrySpanExt;

use crate::{
    delivery::{DeliveryError, DeliveryOutcome},
    event::{DeliveryReceipt, Event, TracedEvent},
    event_index::EventIndex,
    journal::{JournalRecord, recover},
    metrics::SpoolMetrics,
    retry::{RetrySchedule, current_unix_ms},
    storage::{StorageError, StorageWriter},
    test_support::TestServer,
    transport::{ConsoleTransport, DeliveryTransport, HttpTransport},
};

#[tokio::test(flavor = "current_thread")]
async fn worker_closes_results_when_input_is_empty_and_closed() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("events.jsonl");

    let event_index = Arc::new(Mutex::new(EventIndex::default()));

    let (storage, writer_handle) = StorageWriter::start_writer(&path, event_index)
        .await
        .unwrap();
    let (sender, receiver) = mpsc::channel::<TracedEvent>(1);
    let (results_sender, mut results_receiver) = mpsc::channel::<DeliveryOutcome>(1);
    drop(sender);
    let worker = DeliveryWorker::new(
        receiver,
        results_sender,
        WorkerLimits::default(),
        Arc::new(ConsoleTransport),
        storage,
        Arc::new(HashMap::new()),
        Arc::new(SpoolMetrics::new(&global::meter("spool"))),
    );

    worker.run().await.unwrap();
    writer_handle.await.unwrap();

    assert!(results_receiver.is_closed());
    assert!(results_receiver.recv().await.is_none());
}

#[tokio::test(flavor = "current_thread")]
async fn worker_reports_closed_results_channel() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("events.jsonl");

    let event_index = Arc::new(Mutex::new(EventIndex::default()));

    let (storage, writer_handle) = StorageWriter::start_writer(&path, event_index)
        .await
        .unwrap();
    let (sender, receiver) = mpsc::channel::<TracedEvent>(1);
    let (results_sender, results_receiver) = mpsc::channel::<DeliveryOutcome>(1);
    sender
        .send(TracedEvent {
            context: tracing::Span::current().context(),
            event: Event::new(42, "invoice.created"),
        })
        .await
        .unwrap();
    drop(sender);
    drop(results_receiver);
    let worker = DeliveryWorker::new(
        receiver,
        results_sender,
        WorkerLimits::default(),
        Arc::new(ConsoleTransport),
        storage,
        Arc::new(HashMap::new()),
        Arc::new(SpoolMetrics::new(&global::meter("spool"))),
    );

    let result = worker.run().await;
    writer_handle.await.unwrap();

    assert!(matches!(result, Err(WorkerError::ResultsChannelClosed)));
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn scheduled_retry_preserves_event_and_attempt() {
    let mut retries = DelayQueue::<ScheduledDelivery>::new();
    retries.insert(
        ScheduledDelivery {
            traced_event: TracedEvent::new(
                tracing::Span::current().context(),
                Event::new(42, "invoice.created"),
            ),
            attempt: 2,
        },
        Duration::from_millis(200),
    );

    let expired = retries.next().await.expect("retry should expire");
    let delivery = expired.into_inner();

    assert_eq!(delivery.traced_event.event.id(), 42);
    assert_eq!(delivery.traced_event.event.topic(), "invoice.created");
    assert_eq!(delivery.attempt, 2);
    assert!(retries.is_empty());
}

#[tokio::test(flavor = "current_thread")]
async fn join_set_collects_all_task_results() {
    let mut tasks = JoinSet::<u64>::new();

    for value in [10, 20, 30] {
        tasks.spawn(async move { value });
    }

    let mut results = Vec::new();

    while let Some(result) = tasks.join_next().await {
        results.push(result.expect("task should complete successfully"));
    }

    results.sort_unstable();

    assert_eq!(results, vec![10, 20, 30]);
    assert!(tasks.is_empty());
}

#[tokio::test(flavor = "current_thread")]
async fn semaphore_limits_available_permits() {
    let semaphore = Arc::new(Semaphore::new(2));

    let first_permit = Arc::clone(&semaphore)
        .acquire_owned()
        .await
        .expect("semaphore should be open");
    let _second_permit = Arc::clone(&semaphore)
        .acquire_owned()
        .await
        .expect("semaphore should be open");

    assert_eq!(semaphore.available_permits(), 0);
    assert!(matches!(
        Arc::clone(&semaphore).try_acquire_owned(),
        Err(TryAcquireError::NoPermits)
    ));

    drop(first_permit);

    assert_eq!(semaphore.available_permits(), 1);

    let _replacement_permit = Arc::clone(&semaphore)
        .try_acquire_owned()
        .expect("dropping a permit should free capacity");

    assert_eq!(semaphore.available_permits(), 0);
}

#[tokio::test(flavor = "current_thread")]
async fn concurrent_worker_delivers_all_events() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("events.jsonl");
    let event_index = Arc::new(Mutex::new(EventIndex::default()));
    let (storage, writer_handle) = StorageWriter::start_writer(&path, event_index)
        .await
        .unwrap();
    let (sender, receiver) = mpsc::channel::<TracedEvent>(4);
    let (results_sender, mut results_receiver) = mpsc::channel::<DeliveryOutcome>(4);
    let worker = DeliveryWorker::new(
        receiver,
        results_sender,
        WorkerLimits::default(),
        Arc::new(ConsoleTransport),
        storage,
        Arc::new(HashMap::new()),
        Arc::new(SpoolMetrics::new(&global::meter("spool"))),
    );
    let worker_handle = tokio::spawn(worker.run());
    let collector_handle = tokio::spawn(async move {
        let mut outcomes = Vec::new();

        while let Some(outcome) = results_receiver.recv().await {
            outcomes.push(outcome);
        }

        outcomes
    });
    let input_handle = tokio::spawn(async move {
        for id in 1..=6 {
            sender
                .send(TracedEvent::new(
                    tracing::Span::current().context(),
                    Event::new(id, "test.event"),
                ))
                .await
                .expect("worker should receive all events");
        }
    });

    input_handle
        .await
        .expect("input task should complete successfully");

    worker_handle
        .await
        .expect("worker task should complete successfully")
        .expect("delivery tasks should complete successfully");
    writer_handle.await.unwrap();
    let outcomes = collector_handle.await.unwrap();
    let mut receipts: Vec<DeliveryReceipt> = outcomes
        .into_iter()
        .collect::<Result<Vec<_>, _>>()
        .expect("all deliveries should succeed");

    assert_eq!(receipts.len(), 6);
    receipts.sort_unstable_by_key(DeliveryReceipt::event_id);

    assert_eq!(
        receipts,
        vec![
            DeliveryReceipt::success(1),
            DeliveryReceipt::success(2),
            DeliveryReceipt::success(3),
            DeliveryReceipt::success(4),
            DeliveryReceipt::success(5),
            DeliveryReceipt::success(6),
        ]
    );
}

#[tokio::test(flavor = "current_thread")]
async fn join_handle_returns_task_result() {
    let handle: tokio::task::JoinHandle<u64> = tokio::spawn(async { 42_u64 });

    let result = handle.await.expect("task should complete successfully");

    assert_eq!(result, 42_u64);
}

#[tokio::test(flavor = "current_thread")]
async fn delivery_worker_processes_all_events() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("events.jsonl");
    let event_index = Arc::new(Mutex::new(EventIndex::default()));
    let (storage, writer_handle) = StorageWriter::start_writer(&path, event_index)
        .await
        .unwrap();
    let (sender, receiver) = mpsc::channel::<TracedEvent>(3);
    let (results_sender, mut results_receiver) = mpsc::channel::<DeliveryOutcome>(4);
    let worker = DeliveryWorker::new(
        receiver,
        results_sender,
        WorkerLimits::default(),
        Arc::new(ConsoleTransport),
        storage,
        Arc::new(HashMap::new()),
        Arc::new(SpoolMetrics::new(&global::meter("spool"))),
    );
    let worker_handle = tokio::spawn(async move { worker.run().await });
    let collector_handle = tokio::spawn(async move {
        let mut outcomes = Vec::new();

        while let Some(outcome) = results_receiver.recv().await {
            outcomes.push(outcome);
        }

        outcomes
    });

    let event_count = 5usize;

    let producer = tokio::spawn(async move {
        for index in 0..event_count as u64 {
            let context = tracing::Span::current().context();
            let event = Event::new(index, "test.event");
            let traced_event = TracedEvent::new(context, event);
            sender
                .send(traced_event)
                .await
                .expect("receiver should be open");
        }
    });

    worker_handle
        .await
        .expect("worker task should complete successfully")
        .expect("delivery tasks should complete successfully");
    writer_handle.await.unwrap();
    let outcomes = collector_handle.await.unwrap();
    let mut receipts: Vec<DeliveryReceipt> = outcomes
        .into_iter()
        .collect::<Result<Vec<_>, _>>()
        .expect("all deliveries should succeed");

    producer.await.unwrap();

    assert_eq!(receipts.len(), 5);
    receipts.sort_unstable_by_key(DeliveryReceipt::event_id);

    assert_eq!(
        receipts,
        vec![
            DeliveryReceipt::success(0),
            DeliveryReceipt::success(1),
            DeliveryReceipt::success(2),
            DeliveryReceipt::success(3),
            DeliveryReceipt::success(4),
        ]
    );
}

#[tokio::test]
async fn worker_retries_temporary_http_failure() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("events.jsonl");
    let event_index = Arc::new(Mutex::new(EventIndex::default()));
    let (storage, writer_handle) = StorageWriter::start_writer(&path, event_index)
        .await
        .unwrap();
    let started_at = current_unix_ms().unwrap();
    let request_count = Arc::new(AtomicUsize::new(0));
    let router = Router::new()
        .route(
            "/deliver",
            post(|State(count): State<Arc<AtomicUsize>>| async move {
                count.fetch_add(1, Ordering::Relaxed);
                StatusCode::SERVICE_UNAVAILABLE
            }),
        )
        .with_state(Arc::clone(&request_count));
    let server = TestServer::start(router).await;
    let transport: Arc<dyn DeliveryTransport> =
        Arc::new(HttpTransport::new(server.endpoint.clone()).unwrap());
    let (event_tx, event_rx) = mpsc::channel::<TracedEvent>(1);
    let (results_tx, mut results_rx) = mpsc::channel::<DeliveryOutcome>(4);
    let worker = DeliveryWorker::new(
        event_rx,
        results_tx,
        WorkerLimits::new(1, 4),
        transport,
        storage,
        Arc::new(HashMap::new()),
        Arc::new(SpoolMetrics::new(&global::meter("spool"))),
    );
    let worker_handle = tokio::spawn(worker.run());

    event_tx
        .send(TracedEvent {
            context: tracing::Span::current().context(),
            event: Event::new(42, "invoice.created"),
        })
        .await
        .unwrap();
    drop(event_tx);
    let result = timeout(Duration::from_secs(5), results_rx.recv())
        .await
        .expect("worker did not produce a result")
        .expect("results channel closed without a result");
    timeout(Duration::from_secs(5), worker_handle)
        .await
        .expect("worker did not finish")
        .expect("worker task panicked")
        .expect("worker failed");
    timeout(Duration::from_secs(5), writer_handle)
        .await
        .expect("storage writer did not finish")
        .expect("storage writer panicked");
    timeout(Duration::from_secs(5), server.shutdown())
        .await
        .expect("test server did not shut down");

    assert_eq!(request_count.load(Ordering::Relaxed), 3);
    let content = tokio::fs::read_to_string(&path).await.unwrap();
    let records: Vec<JournalRecord> = content
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(records.len(), 2);
    for (record, (attempt, minimum_delay)) in records.iter().zip([(2, 200), (3, 400)]) {
        let JournalRecord::RetryScheduled {
            id,
            next_attempt,
            due_at_unix_ms,
        } = record
        else {
            panic!("expected a persisted retry schedule");
        };
        assert_eq!(*id, 42);
        assert_eq!(*next_attempt, attempt);
        assert!(*due_at_unix_ms >= started_at + minimum_delay);
    }
    assert_eq!(
        result,
        Err(DeliveryError::Unavailable {
            event_id: 42,
            status: Some(503),
        })
    );
    assert_eq!(
        results_rx.try_recv(),
        Err(mpsc::error::TryRecvError::Disconnected)
    );
}

#[tokio::test]
async fn worker_resumes_persisted_last_attempt() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("events.jsonl");
    let event_index = Arc::new(Mutex::new(EventIndex::default()));
    let (storage, writer_handle) = StorageWriter::start_writer(&path, event_index)
        .await
        .unwrap();
    storage
        .append(JournalRecord::Accepted {
            id: 42,
            topic: "invoice.created".to_owned(),
            idempotency_key: None,
        })
        .await
        .unwrap();
    storage
        .append(JournalRecord::RetryScheduled {
            id: 42,
            next_attempt: 3,
            due_at_unix_ms: 0,
        })
        .await
        .unwrap();
    let recovered = recover(&path).await.unwrap();
    let content_before = tokio::fs::read(&path).await.unwrap();

    let request_count = Arc::new(AtomicUsize::new(0));
    let router = Router::new()
        .route(
            "/deliver",
            post(|State(count): State<Arc<AtomicUsize>>| async move {
                count.fetch_add(1, Ordering::Relaxed);
                StatusCode::SERVICE_UNAVAILABLE
            }),
        )
        .with_state(Arc::clone(&request_count));
    let server = TestServer::start(router).await;
    let transport = Arc::new(HttpTransport::new(server.endpoint.clone()).unwrap());
    let (event_tx, event_rx) = mpsc::channel(1);
    let (results_tx, mut results_rx) = mpsc::channel(1);
    let worker = DeliveryWorker::new(
        event_rx,
        results_tx,
        WorkerLimits::new(1, 1),
        transport,
        storage,
        Arc::new(recovered.retry_schedules),
        Arc::new(SpoolMetrics::new(&global::meter("spool"))),
    );
    let worker_handle = tokio::spawn(worker.run());
    for event in recovered.events {
        let context = tracing::Span::current().context();
        let traced_event = TracedEvent::new(context, event);
        event_tx.send(traced_event).await.unwrap();
    }
    drop(event_tx);

    let result = timeout(Duration::from_secs(5), results_rx.recv())
        .await
        .unwrap()
        .unwrap();
    timeout(Duration::from_secs(5), worker_handle)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    timeout(Duration::from_secs(5), writer_handle)
        .await
        .unwrap()
        .unwrap();
    timeout(Duration::from_secs(5), server.shutdown())
        .await
        .unwrap();

    assert_eq!(request_count.load(Ordering::Relaxed), 1);
    assert_eq!(
        result,
        Err(DeliveryError::Unavailable {
            event_id: 42,
            status: Some(503)
        })
    );
    assert_eq!(
        results_rx.try_recv(),
        Err(mpsc::error::TryRecvError::Disconnected)
    );
    // The last attempt must not schedule another retry.
    assert_eq!(tokio::fs::read(&path).await.unwrap(), content_before);
}

#[tokio::test]
async fn worker_stops_when_retry_storage_is_unavailable() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("events.jsonl");
    let event_index = Arc::new(Mutex::new(EventIndex::default()));
    let (storage, writer_handle) = StorageWriter::start_writer(&path, event_index)
        .await
        .unwrap();
    writer_handle.abort();
    assert!(writer_handle.await.unwrap_err().is_cancelled());

    let request_count = Arc::new(AtomicUsize::new(0));
    let router = Router::new()
        .route(
            "/deliver",
            post(|State(count): State<Arc<AtomicUsize>>| async move {
                count.fetch_add(1, Ordering::Relaxed);
                StatusCode::SERVICE_UNAVAILABLE
            }),
        )
        .with_state(Arc::clone(&request_count));
    let server = TestServer::start(router).await;
    let transport = Arc::new(HttpTransport::new(server.endpoint.clone()).unwrap());
    let (event_tx, event_rx) = mpsc::channel(1);
    let (results_tx, mut results_rx) = mpsc::channel(1);
    let worker = DeliveryWorker::new(
        event_rx,
        results_tx,
        WorkerLimits::new(1, 1),
        transport,
        storage,
        Arc::new(HashMap::new()),
        Arc::new(SpoolMetrics::new(&global::meter("spool"))),
    );
    event_tx
        .send(TracedEvent::new(
            tracing::Span::current().context(),
            Event::new(42, "invoice.created"),
        ))
        .await
        .unwrap();
    drop(event_tx);

    let result = timeout(Duration::from_secs(5), worker.run()).await.unwrap();
    timeout(Duration::from_secs(5), server.shutdown())
        .await
        .unwrap();

    assert!(matches!(
        result,
        Err(WorkerError::Storage(StorageError::WriterStopped))
    ));
    assert_eq!(request_count.load(Ordering::Relaxed), 1);
    assert_eq!(
        results_rx.try_recv(),
        Err(mpsc::error::TryRecvError::Disconnected)
    );
    assert!(tokio::fs::read(&path).await.unwrap().is_empty());
}

#[tokio::test(flavor = "current_thread")]
async fn worker_waits_for_recovered_retry_and_preserves_capacity() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("events.jsonl");
    let event_index = Arc::new(Mutex::new(EventIndex::default()));
    let (storage, writer_handle) = StorageWriter::start_writer(&path, event_index)
        .await
        .unwrap();
    let recovered_retries = Arc::new(HashMap::from([(
        42,
        RetrySchedule {
            next_attempt: 3,
            due_at_unix_ms: current_unix_ms().unwrap() + 60_000,
        },
    )]));
    let (event_tx, event_rx) = mpsc::channel(1);
    let (results_tx, mut results_rx) = mpsc::channel(2);
    let worker = DeliveryWorker::new(
        event_rx,
        results_tx,
        WorkerLimits::new(1, 1),
        Arc::new(ConsoleTransport),
        storage,
        recovered_retries,
        Arc::new(SpoolMetrics::new(&global::meter("spool"))),
    );

    // Poll the worker directly to synchronize with input consumption without sleeps.
    tokio::time::pause();
    event_tx
        .try_send(TracedEvent::new(
            tracing::Span::current().context(),
            Event::new(42, "invoice.created"),
        ))
        .unwrap();
    {
        let running = worker.run();
        tokio::pin!(running);
        assert!(futures_util::poll!(&mut running).is_pending());
        assert_eq!(event_tx.capacity(), 1);

        event_tx
            .try_send(TracedEvent::new(
                tracing::Span::current().context(),
                Event::new(43, "invoice.created"),
            ))
            .unwrap();
        assert!(futures_util::poll!(&mut running).is_pending());
        // The waiting recovered retry already fills max_tracked = 1.
        assert_eq!(event_tx.capacity(), 0);

        tokio::time::advance(Duration::from_secs(30)).await;
        assert!(futures_util::poll!(&mut running).is_pending());
        assert_eq!(event_tx.capacity(), 0);
        assert_eq!(results_rx.try_recv(), Err(mpsc::error::TryRecvError::Empty));

        drop(event_tx);
        tokio::time::advance(Duration::from_secs(31)).await;
        timeout(Duration::from_secs(5), &mut running)
            .await
            .unwrap()
            .unwrap();
    }
    tokio::time::resume();
    timeout(Duration::from_secs(5), writer_handle)
        .await
        .unwrap()
        .unwrap();

    assert_eq!(
        results_rx.recv().await.unwrap(),
        Ok(DeliveryReceipt::success(42))
    );
    assert_eq!(
        results_rx.recv().await.unwrap(),
        Ok(DeliveryReceipt::success(43))
    );
    assert!(results_rx.recv().await.is_none());
    assert!(tokio::fs::read(&path).await.unwrap().is_empty());
}

#[tokio::test]
async fn worker_does_not_retry_rejected_event() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("events.jsonl");
    let event_index = Arc::new(Mutex::new(EventIndex::default()));
    let (storage, writer_handle) = StorageWriter::start_writer(&path, event_index)
        .await
        .unwrap();
    let request_count = Arc::new(AtomicUsize::new(0));
    let router = Router::new()
        .route(
            "/deliver",
            post(|State(count): State<Arc<AtomicUsize>>| async move {
                count.fetch_add(1, Ordering::Relaxed);
                StatusCode::BAD_REQUEST
            }),
        )
        .with_state(Arc::clone(&request_count));
    let server = TestServer::start(router).await;
    let transport: Arc<dyn DeliveryTransport> =
        Arc::new(HttpTransport::new(server.endpoint.clone()).unwrap());
    let (event_tx, event_rx) = mpsc::channel::<TracedEvent>(1);
    let (results_tx, mut results_rx) = mpsc::channel::<DeliveryOutcome>(4);
    let worker = DeliveryWorker::new(
        event_rx,
        results_tx,
        WorkerLimits::new(1, 4),
        transport,
        storage,
        Arc::new(HashMap::new()),
        Arc::new(SpoolMetrics::new(&global::meter("spool"))),
    );
    let worker_handle = tokio::spawn(worker.run());

    event_tx
        .send(TracedEvent::new(
            tracing::Span::current().context(),
            Event::new(42, "invoice.created"),
        ))
        .await
        .unwrap();
    drop(event_tx);
    let result = timeout(Duration::from_secs(5), results_rx.recv())
        .await
        .expect("worker did not produce a result")
        .expect("results channel closed without a result");
    timeout(Duration::from_secs(5), worker_handle)
        .await
        .expect("worker did not finish")
        .expect("worker task panicked")
        .expect("worker failed");
    timeout(Duration::from_secs(5), writer_handle)
        .await
        .expect("storage writer did not finish")
        .expect("storage writer panicked");
    timeout(Duration::from_secs(5), server.shutdown())
        .await
        .expect("test server did not shut down");

    assert_eq!(request_count.load(Ordering::Relaxed), 1);
    assert_eq!(
        result,
        Err(DeliveryError::Rejected {
            event_id: 42,
            status: 400,
        })
    );
    assert_eq!(
        results_rx.try_recv(),
        Err(mpsc::error::TryRecvError::Disconnected)
    );
}
