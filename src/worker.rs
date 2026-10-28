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
}

impl DeliveryWorker {
    pub(crate) fn new(
        receiver: mpsc::Receiver<Event>,
        results_sender: mpsc::Sender<DeliveryOutcome>,
        limits: WorkerLimits,
    ) -> Self {
        Self {
            receiver,
            results_sender,
            limits,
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
                        spawn_attempt(&mut tasks, delivery);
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

fn spawn_attempt(tasks: &mut JoinSet<AttemptOutcome>, delivery: ScheduledDelivery) {
    tasks.spawn(async move {
        let result = attempt_with_timeout(&delivery.event, delivery.attempt).await;

        (delivery, result)
    });
}

#[cfg(test)]
mod tests {
    use std::{sync::Arc, time::Duration};

    use futures_util::StreamExt;
    use tokio::{
        sync::{Semaphore, TryAcquireError, mpsc},
        task::JoinSet,
    };
    use tokio_util::{sync::CancellationToken, time::DelayQueue};

    use crate::{
        delivery::{DeliveryError, DeliveryOutcome},
        event::{DeliveryReceipt, Event},
        producer::produce_events,
        worker::{DeliveryWorker, ScheduledDelivery, WorkerLimits},
    };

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
    async fn worker_continues_after_delivery_failure() {
        let (results_sender, mut results_receiver) = mpsc::channel::<DeliveryOutcome>(4);

        let (sender, receiver) = mpsc::channel::<Event>(2);
        let worker = DeliveryWorker::new(receiver, results_sender, WorkerLimits::default());
        let worker_handle = tokio::spawn(worker.run());

        let collector_handle = tokio::spawn(async move {
            let mut outcomes = Vec::new();

            while let Some(outcome) = results_receiver.recv().await {
                outcomes.push(outcome);
            }

            outcomes
        });

        let events = vec![
            Event::new(1, "user.created"),
            Event::new(2, "simulation.reject"),
            Event::new(3, "invoice.created"),
        ];
        let producer = tokio::spawn(produce_events(
            "Test",
            events,
            sender,
            CancellationToken::default(),
        ));

        let queued_count = producer
            .await
            .expect("producer task should complete successfully")
            .expect("worker should receive all events");
        assert_eq!(queued_count, 3);

        worker_handle
            .await
            .expect("worker task should complete successfully")
            .expect("a delivery failure should not stop the worker");

        let outcomes = collector_handle.await.unwrap();

        assert_eq!(outcomes.len(), 3);

        let mut receipts = Vec::new();
        let mut errors = Vec::new();

        for outcome in outcomes {
            match outcome {
                Ok(receipt) => receipts.push(receipt),
                Err(error) => errors.push(error),
            }
        }

        assert_eq!(receipts.len(), 2);
        receipts.sort_unstable_by_key(DeliveryReceipt::event_id);

        assert_eq!(
            receipts,
            vec![DeliveryReceipt::success(1), DeliveryReceipt::success(3)]
        );
        assert_eq!(errors, vec![DeliveryError::Rejected { event_id: 2 }]);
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
        let worker = DeliveryWorker::new(receiver, results_sender, WorkerLimits::default());
        let worker_handle = tokio::spawn(worker.run());
        let collector_handle = tokio::spawn(async move {
            let mut outcomes = Vec::new();

            while let Some(outcome) = results_receiver.recv().await {
                outcomes.push(outcome);
            }

            outcomes
        });
        let events = (1..=6).map(|id| Event::new(id, "test.event")).collect();
        let producer = tokio::spawn(produce_events(
            "Test",
            events,
            sender,
            CancellationToken::default(),
        ));

        let queued_count = producer
            .await
            .expect("producer task should complete successfully")
            .expect("worker should receive all events");
        assert_eq!(queued_count, 6);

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
    async fn multiple_producers_deliver_all_events() {
        let (sender, receiver) = mpsc::channel::<Event>(2);
        let (results_sender, mut results_receiver) = mpsc::channel::<DeliveryOutcome>(4);
        let second_sender = sender.clone();
        let worker = DeliveryWorker::new(receiver, results_sender, WorkerLimits::default());
        let worker_handle = tokio::spawn(worker.run());
        let collector_handle = tokio::spawn(async move {
            let mut outcomes = Vec::new();

            while let Some(outcome) = results_receiver.recv().await {
                outcomes.push(outcome);
            }

            outcomes
        });

        let first_producer = tokio::spawn(produce_events(
            "System",
            vec![Event::new(1, "user.created"), Event::new(2, "user.updated")],
            sender,
            CancellationToken::default(),
        ));
        let second_producer = tokio::spawn(produce_events(
            "Billing",
            vec![
                Event::new(3, "invoice.created"),
                Event::new(4, "invoice.paid"),
            ],
            second_sender,
            CancellationToken::default(),
        ));

        for producer in [first_producer, second_producer] {
            let queued_count = producer
                .await
                .expect("producer task should complete successfully")
                .expect("worker should receive all events");
            assert_eq!(queued_count, 2);
        }

        worker_handle
            .await
            .expect("worker task should complete successfully")
            .expect("delivery tasks should complete successfully");

        let outcomes = collector_handle.await.unwrap();

        let mut receipts: Vec<DeliveryReceipt> = outcomes
            .into_iter()
            .collect::<Result<Vec<_>, _>>()
            .expect("all deliveries should succeed");

        assert_eq!(receipts.len(), 4);
        receipts.sort_unstable_by_key(DeliveryReceipt::event_id);

        assert_eq!(
            receipts,
            vec![
                DeliveryReceipt::success(1),
                DeliveryReceipt::success(2),
                DeliveryReceipt::success(3),
                DeliveryReceipt::success(4),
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
        let worker = DeliveryWorker::new(receiver, results_sender, WorkerLimits::default());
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

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn worker_continues_after_timeout() {
        let (sender, receiver) = mpsc::channel::<Event>(3);
        let (results_sender, mut results_receiver) = mpsc::channel::<DeliveryOutcome>(4);

        let worker = DeliveryWorker::new(receiver, results_sender, WorkerLimits::default());
        let worker_handle = tokio::spawn(async move { worker.run().await });
        let collector_handle = tokio::spawn(async move {
            let mut outcomes = Vec::new();

            while let Some(outcome) = results_receiver.recv().await {
                outcomes.push(outcome);
            }

            outcomes
        });

        let events = vec![
            Event::new(1, "user.created"),
            Event::new(2, "user.updated"),
            Event::new(8, "simulation.flaky"),
            Event::new(10, "simulation.timeout"),
        ];

        let producer = tokio::spawn(async move {
            produce_events("System", events, sender, CancellationToken::default()).await
        });
        worker_handle.await.unwrap().unwrap();

        let outcomes = collector_handle.await.unwrap();

        let queued_count = producer.await.unwrap().unwrap();

        let delivered_count = outcomes.iter().filter(|outcome| outcome.is_ok()).count();
        let failed_count = outcomes.iter().filter(|outcome| outcome.is_err()).count();

        assert_eq!(queued_count, 4);
        assert_eq!(delivered_count, 3);
        assert_eq!(failed_count, 1);

        let mut delivered_ids: Vec<_> = outcomes
            .iter()
            .filter_map(|outcome| outcome.as_ref().ok())
            .map(|receipt| receipt.event_id())
            .collect();
        delivered_ids.sort_unstable();

        assert_eq!(delivered_ids, vec![1, 2, 8]);
    }
}
