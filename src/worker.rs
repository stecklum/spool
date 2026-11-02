use std::sync::Arc;

use futures_util::StreamExt;
use tokio::{
    sync::mpsc,
    task::{JoinError, JoinSet},
};
use tokio_util::time::DelayQueue;

use crate::{
    delivery::{DeliveryError, DeliveryOutcome, attempt_with_timeout},
    event::{DeliveryReceipt, Event},
    retry::RetryPolicy,
    transport::DeliveryTransport,
};

#[derive(Debug, Clone, Copy)]
pub(crate) struct WorkerLimits {
    max_concurrent: usize,
    max_tracked: usize,
}

impl WorkerLimits {
    pub(crate) fn new(max_concurrent: usize, max_tracked: usize) -> Self {
        assert!(max_concurrent > 0);
        assert!(max_tracked >= max_concurrent);

        Self {
            max_concurrent,
            max_tracked,
        }
    }
}

impl Default for WorkerLimits {
    fn default() -> Self {
        WorkerLimits::new(3, 12)
    }
}

#[derive(Debug)]
pub(crate) enum WorkerError {
    TaskJoin(JoinError),
    ResultsChannelClosed,
}

impl std::error::Error for WorkerError {}

impl std::fmt::Display for WorkerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            WorkerError::TaskJoin(join_error) => {
                write!(f, "error delivering event: {};", join_error)
            }
            WorkerError::ResultsChannelClosed => {
                write!(f, "results channel was unexpectedly closed")
            }
        }
    }
}

#[derive(Debug)]
struct ScheduledDelivery {
    event: Event,
    attempt: u32,
}

type AttemptOutcome = (ScheduledDelivery, Result<DeliveryReceipt, DeliveryError>);

pub(crate) struct DeliveryWorker {
    receiver: mpsc::Receiver<Event>,
    results_sender: mpsc::Sender<DeliveryOutcome>,
    limits: WorkerLimits,
    transport: Arc<dyn DeliveryTransport>,
}

impl DeliveryWorker {
    pub(crate) fn new(
        receiver: mpsc::Receiver<Event>,
        results_sender: mpsc::Sender<DeliveryOutcome>,
        limits: WorkerLimits,
        transport: Arc<dyn DeliveryTransport>,
    ) -> Self {
        Self {
            receiver,
            results_sender,
            limits,
            transport,
        }
    }

    // Der Worker wird nicht abgebrochen: Er verarbeitet bei Shutdown auch
    // bereits angenommene Events sowie alle ausstehenden Retries.
    pub(crate) async fn run(mut self) -> Result<(), WorkerError> {
        let policy = RetryPolicy::default();
        let mut tasks = JoinSet::<AttemptOutcome>::new();
        let mut retries = DelayQueue::<ScheduledDelivery>::new();
        let mut channel_closed = false;

        loop {
            // Auch die ausstehenden Wiederholungen müssen abgearbeitet sein.
            if channel_closed && tasks.is_empty() && retries.is_empty() {
                break;
            }

            tokio::select! {
                // Eine Task liefert ihr Event und das Ergebnis genau eines Versuchs.
                completed = tasks.join_next(), if !tasks.is_empty() => {
                    if let Some(join_result) = completed {
                        let (delivery, attempt_result) = join_result.map_err(WorkerError::TaskJoin)?;

                        let final_outcome: Option<DeliveryOutcome> = match attempt_result {
                            Ok(receipt) => Some(Ok(receipt)),

                            Err(error) => {
                                if error.is_retryable() && let Some(delay) = policy.delay_after(delivery.attempt) {
                                    let next_delivery = ScheduledDelivery {
                                            event: delivery.event,
                                            attempt: delivery.attempt + 1,
                                        };
                                    retries.insert(next_delivery, delay);
                                    None
                                } else {
                                    Some(Err(error))
                                }
                            }
                        };

                        if let Some(outcome) = final_outcome {
                            self.results_sender.send(outcome).await.map_err(|_| WorkerError::ResultsChannelClosed)?
                        }
                    }
                }

                // Ein geplanter Retry ist fällig und es ist ein Task-Platz frei.
                expired = retries.next(),
                    if !retries.is_empty()
                        && tasks.len() < self.limits.max_concurrent => {
                    if let Some(expired) = expired {
                        let delivery = expired.into_inner();
                        spawn_attempt(&mut tasks, delivery, Arc::clone(&self.transport));
                    }
                }

                // Nur neue Events zählen zusätzlich zum Worker-Gesamtbestand.
                event = self.receiver.recv(),
                    if !channel_closed
                        && tasks.len() < self.limits.max_concurrent
                        && tasks.len() + retries.len() < self.limits.max_tracked => {
                    match event {
                        Some(event) => {
                            spawn_attempt(
                                &mut tasks,
                                ScheduledDelivery { event, attempt: 1 },
                                Arc::clone(&self.transport)
                            );
                        }
                        None => {
                            channel_closed = true;
                        }
                    }
                }
            }
        }

        Ok(())
    }
}

fn spawn_attempt(
    tasks: &mut JoinSet<AttemptOutcome>,
    delivery: ScheduledDelivery,
    transport: Arc<dyn DeliveryTransport>,
) {
    tasks.spawn(async move {
        let result = attempt_with_timeout(transport.as_ref(), &delivery.event).await;

        (delivery, result)
    });
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        time::Duration,
    };

    use axum::{Router, extract::State, http::StatusCode, routing::post};
    use futures_util::StreamExt;
    use tokio::{
        sync::{Semaphore, TryAcquireError, mpsc},
        task::JoinSet,
        time::timeout,
    };
    use tokio_util::time::DelayQueue;

    use crate::{
        delivery::{DeliveryError, DeliveryOutcome},
        event::{DeliveryReceipt, Event},
        test_support::TestServer,
        transport::{ConsoleTransport, DeliveryTransport, HttpTransport},
        worker::{DeliveryWorker, ScheduledDelivery, WorkerLimits},
    };

    #[tokio::test(flavor = "current_thread")]
    async fn worker_closes_results_when_input_is_empty_and_closed() {
        let (sender, receiver) = mpsc::channel::<Event>(1);
        let (results_sender, mut results_receiver) = mpsc::channel::<DeliveryOutcome>(1);
        drop(sender);
        let worker = DeliveryWorker::new(
            receiver,
            results_sender,
            WorkerLimits::default(),
            Arc::new(ConsoleTransport),
        );

        worker.run().await.unwrap();

        assert!(results_receiver.is_closed());
        assert!(results_receiver.recv().await.is_none());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn worker_reports_closed_results_channel() {
        let (sender, receiver) = mpsc::channel::<Event>(1);
        let (results_sender, results_receiver) = mpsc::channel::<DeliveryOutcome>(1);
        sender
            .send(Event::new(42, "invoice.created"))
            .await
            .unwrap();
        drop(sender);
        drop(results_receiver);
        let worker = DeliveryWorker::new(
            receiver,
            results_sender,
            WorkerLimits::default(),
            Arc::new(ConsoleTransport),
        );

        let result = worker.run().await;

        assert!(matches!(
            result,
            Err(super::WorkerError::ResultsChannelClosed)
        ));
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn scheduled_retry_preserves_event_and_attempt() {
        let mut retries = DelayQueue::<ScheduledDelivery>::new();
        retries.insert(
            ScheduledDelivery {
                event: Event::new(42, "invoice.created"),
                attempt: 2,
            },
            Duration::from_millis(200),
        );

        let expired = retries.next().await.expect("retry should expire");
        let delivery = expired.into_inner();

        assert_eq!(delivery.event.id(), 42);
        assert_eq!(delivery.event.topic(), "invoice.created");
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
        let (sender, receiver) = mpsc::channel::<Event>(4);
        let (results_sender, mut results_receiver) = mpsc::channel::<DeliveryOutcome>(4);
        let worker = DeliveryWorker::new(
            receiver,
            results_sender,
            WorkerLimits::default(),
            Arc::new(ConsoleTransport),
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
                    .send(Event::new(id, "test.event"))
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
        let (sender, receiver) = mpsc::channel::<Event>(3);
        let (results_sender, mut results_receiver) = mpsc::channel::<DeliveryOutcome>(4);
        let worker = DeliveryWorker::new(
            receiver,
            results_sender,
            WorkerLimits::default(),
            Arc::new(ConsoleTransport),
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
                let event = Event::new(index, "test.event");
                sender.send(event).await.expect("receiver should be open");
            }
        });

        worker_handle
            .await
            .expect("worker task should complete successfully")
            .expect("delivery tasks should complete successfully");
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
        let (event_tx, event_rx) = mpsc::channel::<Event>(1);
        let (results_tx, mut results_rx) = mpsc::channel::<DeliveryOutcome>(4);
        let worker = DeliveryWorker::new(event_rx, results_tx, WorkerLimits::new(1, 4), transport);
        let worker_handle = tokio::spawn(worker.run());

        event_tx
            .send(Event::new(42, "invoice.created"))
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
        timeout(Duration::from_secs(5), server.shutdown())
            .await
            .expect("test server did not shut down");

        assert_eq!(request_count.load(Ordering::Relaxed), 3);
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
    async fn worker_does_not_retry_rejected_event() {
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
        let (event_tx, event_rx) = mpsc::channel::<Event>(1);
        let (results_tx, mut results_rx) = mpsc::channel::<DeliveryOutcome>(4);
        let worker = DeliveryWorker::new(event_rx, results_tx, WorkerLimits::new(1, 4), transport);
        let worker_handle = tokio::spawn(worker.run());

        event_tx
            .send(Event::new(42, "invoice.created"))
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
}
