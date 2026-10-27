use std::{num::NonZeroU32, time::Duration};

use futures_util::StreamExt;
use tokio::{
    sync::mpsc,
    task::JoinSet,
    time::{sleep, timeout},
};
use tokio_util::{sync::CancellationToken, time::DelayQueue};

const ATTEMPT_TIMEOUT: Duration = Duration::from_millis(500);

#[derive(Debug)]
struct Event {
    id: u64,
    topic: String,
}

impl Event {
    fn new(id: u64, topic: &str) -> Self {
        Self {
            id,
            topic: String::from(topic),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
struct DeliveryReceipt {
    event_id: u64,
    delivered: bool,
}

struct DeliveryWorker {
    receiver: mpsc::Receiver<Event>,
}

impl DeliveryWorker {
    fn new(receiver: mpsc::Receiver<Event>) -> Self {
        Self { receiver }
    }

    // Der Worker wird nicht abgebrochen: Er verarbeitet bei Shutdown auch
    // bereits angenommene Events sowie alle ausstehenden Retries.
    async fn run(
        mut self,
    ) -> Result<Vec<Result<DeliveryReceipt, DeliveryError>>, tokio::task::JoinError> {
        const MAX_CONCURRENT_DELIVERIES: usize = 3;
        const MAX_TRACKED_EVENTS: usize = 12;

        let policy = RetryPolicy::default();
        let mut tasks = JoinSet::<AttemptOutcome>::new();
        let mut retries = DelayQueue::<ScheduledDelivery>::new();
        let mut outcomes = Vec::new();
        let mut channel_closed = false;

        loop {
            // Auch die ausstehenden Wiederholungen müssen abgearbeitet sein.
            if channel_closed && tasks.is_empty() && retries.is_empty() {
                println!("Delivery worker finished");
                break;
            }

            tokio::select! {
                // Eine Task liefert ihr Event und das Ergebnis genau eines Versuchs.
                completed = tasks.join_next(), if !tasks.is_empty() => {
                    if let Some(join_result) = completed {
                        let (delivery, result) = join_result?;

                        match result {
                            Ok(receipt) => {
                                // Ein endgültiges Ergebnis, keine Wiederholung.
                                outcomes.push(Ok(receipt));
                            }

                            Err(error) if error.is_retryable() => {
                                match policy.delay_after(delivery.attempt) {
                                    Some(delay) => {
                                        // Der aktuelle Versuch ist bereits beendet.
                                        // Wir speichern das Event für den nächsten Versuch.
                                        let next_delivery = ScheduledDelivery {
                                            event: delivery.event,
                                            attempt: delivery.attempt + 1,
                                        };

                                        retries.insert(next_delivery, delay);
                                    }
                                    None => {
                                        // Maximale Versuchszahl erreicht.
                                        outcomes.push(Err(error));
                                    }
                                }
                            }

                            Err(error) => {
                                // Dauerhaft abgelehnt: keine Wiederholung.
                                outcomes.push(Err(error));
                            }
                        }
                    }
                }

                // Ein geplanter Retry ist fällig und es ist ein Task-Platz frei.
                expired = retries.next(),
                    if !retries.is_empty()
                        && tasks.len() < MAX_CONCURRENT_DELIVERIES => {
                    if let Some(expired) = expired {
                        let delivery = expired.into_inner();
                        spawn_attempt(&mut tasks, delivery);
                    }
                }

                // Nur neue Events zählen zusätzlich zum Worker-Gesamtbestand.
                event = self.receiver.recv(),
                    if !channel_closed
                        && tasks.len() < MAX_CONCURRENT_DELIVERIES
                        && tasks.len() + retries.len() < MAX_TRACKED_EVENTS => {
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

        Ok(outcomes)
    }
}
#[derive(Debug, PartialEq, Eq)]
enum DeliveryError {
    Rejected { event_id: u64 },
    Unavailable { event_id: u64 },
    TimedOut { event_id: u64 },
}

impl DeliveryError {
    fn is_retryable(&self) -> bool {
        matches!(self, Self::Unavailable { .. } | Self::TimedOut { .. })
    }
}

impl std::error::Error for DeliveryError {}

impl std::fmt::Display for DeliveryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DeliveryError::Rejected { event_id } => {
                write!(f, "event #{event_id} was rejected")
            }
            DeliveryError::Unavailable { event_id } => {
                write!(f, "event #{event_id} is unavailable")
            }
            DeliveryError::TimedOut { event_id } => {
                write!(f, "timeout while processing event #{event_id}")
            }
        }
    }
}

#[derive(Debug)]
struct ScheduledDelivery {
    event: Event,
    attempt: u32,
}

#[derive(Debug, Clone, Copy)]
struct RetryPolicy {
    max_attempts: NonZeroU32,
    base_delay: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self::new(NonZeroU32::new(3).unwrap(), Duration::from_millis(200))
    }
}

impl RetryPolicy {
    fn new(max_attempts: NonZeroU32, base_delay: Duration) -> Self {
        Self {
            max_attempts,
            base_delay,
        }
    }

    fn delay_after(&self, failed_attempt: u32) -> Option<Duration> {
        if failed_attempt == 0 || failed_attempt >= self.max_attempts.get() {
            return None;
        }

        let multiplier = 2_u32.checked_pow(failed_attempt - 1)?;
        self.base_delay.checked_mul(multiplier)
    }
}

async fn produce_events(
    source: &'static str,
    events: Vec<Event>,
    sender: mpsc::Sender<Event>,
    shutdown: CancellationToken,
) -> Result<usize, mpsc::error::SendError<Event>> {
    let mut processed_events = 0usize;
    for event in events {
        tokio::select! {
            biased;

            _ = shutdown.cancelled() => {
                println!("[{source}] Producer stopped");
                break;
            }

            reservation = sender.reserve() => {
                match reservation {
                    Ok(permit) => {
                        if shutdown.is_cancelled() {
                            println!("[{source}] Producer stopped");
                            break;
                        }

                        let event_id = event.id;
                        permit.send(event);
                        processed_events += 1;

                        println!("[{source}] Event #{event_id} queued");
                    },
                    Err(_) => return Err(mpsc::error::SendError(event)),
                }
            }
        }
    }
    Ok(processed_events)
}

type AttemptOutcome = (ScheduledDelivery, Result<DeliveryReceipt, DeliveryError>);

fn spawn_attempt(tasks: &mut JoinSet<AttemptOutcome>, delivery: ScheduledDelivery) {
    tasks.spawn(async move {
        let result = attempt_with_timeout(&delivery.event, delivery.attempt).await;

        (delivery, result)
    });
}

async fn attempt_with_timeout(
    event: &Event,
    attempt: u32,
) -> Result<DeliveryReceipt, DeliveryError> {
    timeout(ATTEMPT_TIMEOUT, attempt_delivery(event, attempt))
        .await
        .map_err(|_| DeliveryError::TimedOut { event_id: event.id })
        .and_then(|result| result)
}

#[cfg(test)]
async fn deliver_event(event: Event) -> Result<DeliveryReceipt, DeliveryError> {
    deliver_event_with_policy(event, RetryPolicy::default(), |_| {}).await
}

#[cfg(test)]
async fn deliver_event_with_policy(
    event: Event,
    policy: RetryPolicy,
    mut on_attempt: impl FnMut(u32),
) -> Result<DeliveryReceipt, DeliveryError> {
    let mut attempt = 1;

    loop {
        on_attempt(attempt);

        let attempt_result = attempt_with_timeout(&event, attempt).await;

        match attempt_result {
            Ok(receipt) => return Ok(receipt),
            Err(error) if !error.is_retryable() => {
                return Err(error);
            }
            Err(error) => match policy.delay_after(attempt) {
                Some(delay) => {
                    println!("Delivery failed: {error}. Retrying in {delay:?}");
                    sleep(delay).await;
                    attempt += 1;
                    continue;
                }
                None => return Err(error),
            },
        }
    }
}

async fn attempt_delivery(event: &Event, attempt: u32) -> Result<DeliveryReceipt, DeliveryError> {
    println!(
        "Delivering event #{} [{}], attempt: {}",
        event.id, event.topic, attempt
    );

    let simulated_delay = if event.topic == "simulation.timeout" {
        Duration::from_secs(2)
    } else {
        Duration::from_millis(300)
    };
    sleep(simulated_delay).await;

    if event.topic == "simulation.reject" {
        return Err(DeliveryError::Rejected { event_id: event.id });
    }

    if event.topic == "simulation.flaky" && attempt < 3 {
        return Err(DeliveryError::Unavailable { event_id: event.id });
    }

    if event.topic == "simulation.unavailable" {
        return Err(DeliveryError::Unavailable { event_id: event.id });
    }

    println!("Event #{} delivered", event.id);

    Ok(DeliveryReceipt {
        event_id: event.id,
        delivered: true,
    })
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("SPOOL started\n");

    let (sender, receiver) = mpsc::channel::<Event>(2);

    let system_sender = sender.clone();
    let billing_sender = sender.clone();
    let orders_sender = sender.clone();

    drop(sender);

    let shutdown = CancellationToken::new();

    let worker = DeliveryWorker::new(receiver);
    let worker_handle = tokio::spawn(async move { worker.run().await });

    let system_events = vec![
        Event::new(1, "user.created"),
        Event::new(2, "user.updated"),
        Event::new(7, "simulation.reject"),
        Event::new(8, "simulation.flaky"),
        Event::new(9, "simulation.unavailable"),
        Event::new(10, "simulation.timeout"),
    ];

    let billing_events = vec![
        Event::new(3, "invoice.created"),
        Event::new(4, "invoice.paid"),
    ];

    let orders_events = vec![
        Event::new(5, "order.placed"),
        Event::new(6, "order.shipped"),
    ];

    let system_shutdown = shutdown.clone();
    let billing_shutdown = shutdown.clone();
    let orders_shutdown = shutdown.clone();
    let signal_shutdown = shutdown.clone();

    let signal_handle = tokio::spawn(async move {
        match tokio::signal::ctrl_c().await {
            Ok(()) => {
                println!("Shutdown requested");
                signal_shutdown.cancel();
            }
            Err(error) => {
                eprintln!("Failed to listen for Ctrl+C: {error}");
            }
        }
    });

    let system_producer = tokio::spawn(async move {
        produce_events("System", system_events, system_sender, system_shutdown).await
    });

    let billing_producer = tokio::spawn(async move {
        produce_events("Billing", billing_events, billing_sender, billing_shutdown).await
    });

    let orders_producer = tokio::spawn(async move {
        produce_events("Orders", orders_events, orders_sender, orders_shutdown).await
    });

    let outcomes = worker_handle.await??;

    let producers = vec![system_producer, billing_producer, orders_producer];

    let mut queued_count = 0;

    for producer in producers {
        queued_count += producer.await??;
    }

    signal_handle.abort();

    let delivered_count = outcomes
        .iter()
        .filter(|outcome| matches!(outcome, Ok(receipt) if receipt.delivered))
        .count();
    let failed_count = outcomes.iter().filter(|outcome| outcome.is_err()).count();

    for outcome in &outcomes {
        match outcome {
            Ok(receipt) => println!("Final receipt for event #{}", receipt.event_id),
            Err(error) => eprintln!("Delivery failed: {error}"),
        }
    }

    println!("\n------------------------------------\n");
    println!("Events queued: {queued_count}");
    println!("Events delivered: {delivered_count}");
    println!("Events failed to deliver: {failed_count}");

    if shutdown.is_cancelled() {
        println!("\nSPOOL stopped gracefully");
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::{num::NonZeroU32, sync::Arc, time::Duration};

    use futures_util::StreamExt;
    use tokio::{
        sync::{Semaphore, TryAcquireError, mpsc},
        task::JoinSet,
    };
    use tokio_util::{sync::CancellationToken, time::DelayQueue};

    use crate::{
        DeliveryError, DeliveryReceipt, DeliveryWorker, Event, RetryPolicy, ScheduledDelivery,
        attempt_delivery, deliver_event, deliver_event_with_policy, produce_events,
    };

    #[tokio::test(flavor = "current_thread")]
    async fn flaky_delivery_succeeds_after_retries() {
        let event = Event::new(42, "simulation.flaky");

        for attempt in 1..=2 {
            assert_eq!(
                attempt_delivery(&event, attempt).await,
                Err(DeliveryError::Unavailable { event_id: 42 })
            );
        }

        let expected_receipt = DeliveryReceipt {
            event_id: 42,
            delivered: true,
        };

        assert_eq!(attempt_delivery(&event, 3).await, Ok(expected_receipt));

        let receipt = deliver_event(event)
            .await
            .expect("flaky delivery should eventually succeed");

        assert_eq!(receipt.event_id, 42);
        assert!(receipt.delivered);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn unavailable_delivery_fails_after_max_attempts() {
        let event = Event::new(43, "simulation.unavailable");

        let result = deliver_event(event).await;

        assert_eq!(result, Err(DeliveryError::Unavailable { event_id: 43 }));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn delivery_rejection_returns_error() {
        let event = Event::new(42, "simulation.reject");

        let result = deliver_event(event).await;

        assert_eq!(result, Err(DeliveryError::Rejected { event_id: 42 }));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn worker_continues_after_delivery_failure() {
        let (sender, receiver) = mpsc::channel::<Event>(2);
        let worker = DeliveryWorker::new(receiver);
        let worker_handle = tokio::spawn(worker.run());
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

        let outcomes = worker_handle
            .await
            .expect("worker task should complete successfully")
            .expect("a delivery failure should not stop the worker");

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
        assert!(receipts.iter().all(|receipt| receipt.delivered));

        let mut received_ids: Vec<_> = receipts.iter().map(|receipt| receipt.event_id).collect();
        received_ids.sort_unstable();

        assert_eq!(received_ids, vec![1, 3]);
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
        let worker = DeliveryWorker::new(receiver);
        let worker_handle = tokio::spawn(worker.run());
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

        let outcomes = worker_handle
            .await
            .expect("worker task should complete successfully")
            .expect("delivery tasks should complete successfully");
        let receipts: Vec<DeliveryReceipt> = outcomes
            .into_iter()
            .collect::<Result<Vec<_>, _>>()
            .expect("all deliveries should succeed");

        assert_eq!(receipts.len(), 6);
        assert!(receipts.iter().all(|receipt| receipt.delivered));

        let mut received_ids: Vec<_> = receipts.iter().map(|receipt| receipt.event_id).collect();
        received_ids.sort_unstable();

        assert_eq!(received_ids, vec![1, 2, 3, 4, 5, 6]);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn multiple_producers_deliver_all_events() {
        let (sender, receiver) = mpsc::channel::<Event>(2);
        let second_sender = sender.clone();
        let worker = DeliveryWorker::new(receiver);
        let worker_handle = tokio::spawn(worker.run());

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

        let outcomes = worker_handle
            .await
            .expect("worker task should complete successfully")
            .expect("delivery tasks should complete successfully");
        let receipts: Vec<DeliveryReceipt> = outcomes
            .into_iter()
            .collect::<Result<Vec<_>, _>>()
            .expect("all deliveries should succeed");

        assert_eq!(receipts.len(), 4);
        assert!(receipts.iter().all(|receipt| receipt.delivered));

        let mut received_ids: Vec<_> = receipts.iter().map(|receipt| receipt.event_id).collect();
        received_ids.sort_unstable();

        assert_eq!(received_ids, vec![1, 2, 3, 4]);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn channel_closes_after_last_sender_is_dropped() {
        let (sender, mut receiver) = mpsc::channel::<u64>(2);
        let second_sender = sender.clone();

        assert!(!receiver.is_closed());

        drop(sender);
        assert!(!receiver.is_closed());

        drop(second_sender);
        assert!(receiver.is_closed());
        assert_eq!(receiver.recv().await, None);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn receives_all_events_before_channel_closes() {
        let (sender, mut receiver) = mpsc::channel::<Event>(3);
        let events = [
            Event::new(1, "user.created"),
            Event::new(2, "invoice.created"),
            Event::new(3, "payment.received"),
        ];

        for event in events {
            sender.send(event).await.expect("receiver should be open");
        }
        drop(sender);

        let mut received_ids = Vec::new();

        while let Some(event) = receiver.recv().await {
            received_ids.push(event.id);
        }

        assert_eq!(received_ids, vec![1, 2, 3]);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn bounded_channel_respects_capacity() {
        let (sender, mut receiver) = mpsc::channel::<u64>(1);

        sender.try_send(1).expect("channel should have capacity");

        assert!(matches!(
            sender.try_send(2),
            Err(mpsc::error::TrySendError::Full(2))
        ));

        assert_eq!(receiver.recv().await, Some(1));

        sender.try_send(2).expect("receiving should free capacity");

        assert_eq!(receiver.recv().await, Some(2));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn join_handle_returns_task_result() {
        let handle: tokio::task::JoinHandle<u64> = tokio::spawn(async { 42_u64 });

        let result = handle.await.expect("task should complete successfully");

        assert_eq!(result, 42_u64);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn delivers_event_successfully() {
        let event_id = 42;

        let event = Event {
            id: event_id,
            topic: String::from("test.started"),
        };

        let receipt = deliver_event(event).await.expect("delivery should succeed");

        assert_eq!(receipt.event_id, event_id);
        assert!(receipt.delivered);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn delivers_multiple_events_concurrently() {
        let user_created = Event {
            id: 1,
            topic: String::from("user.created"),
        };

        let invoice_created = Event {
            id: 2,
            topic: String::from("invoice.created"),
        };

        let payment_received = Event {
            id: 3,
            topic: String::from("payment.received"),
        };

        let (user_created_receipt, invoice_created_receipt, payment_received_receipt) = tokio::join!(
            deliver_event(user_created),
            deliver_event(invoice_created),
            deliver_event(payment_received),
        );

        assert_eq!(
            user_created_receipt.expect("user event delivery should succeed"),
            DeliveryReceipt {
                event_id: 1,
                delivered: true,
            }
        );
        assert_eq!(
            invoice_created_receipt.expect("invoice event delivery should succeed"),
            DeliveryReceipt {
                event_id: 2,
                delivered: true,
            }
        );
        assert_eq!(
            payment_received_receipt.expect("payment event delivery should succeed"),
            DeliveryReceipt {
                event_id: 3,
                delivered: true,
            }
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn spawned_tasks_deliver_all_events() {
        let events = vec![
            Event::new(1, "user.created"),
            Event::new(2, "invoice.created"),
            Event::new(3, "payment.received"),
        ];

        let mut handles = Vec::new();

        for event in events {
            let handle = tokio::spawn(deliver_event(event));

            handles.push(handle);
        }

        let mut receipts = Vec::new();

        for handle in handles {
            let receipt = handle
                .await
                .expect("task should complete successfully")
                .expect("delivery should succeed");
            receipts.push(receipt);
        }

        assert_eq!(
            receipts,
            vec![
                DeliveryReceipt {
                    event_id: 1,
                    delivered: true,
                },
                DeliveryReceipt {
                    event_id: 2,
                    delivered: true,
                },
                DeliveryReceipt {
                    event_id: 3,
                    delivered: true,
                },
            ]
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn delivery_worker_processes_all_events() {
        let (sender, receiver) = mpsc::channel::<Event>(3);
        let worker = DeliveryWorker::new(receiver);
        let worker_handle = tokio::spawn(async move { worker.run().await });
        let event_count = 5usize;

        let producer = tokio::spawn(async move {
            for index in 0..event_count as u64 {
                let event = Event::new(index, "test.event");
                sender.send(event).await.expect("receiver should be open");
            }
        });

        let outcomes = worker_handle
            .await
            .expect("worker task should complete successfully")
            .expect("delivery tasks should complete successfully");
        let receipts: Vec<DeliveryReceipt> = outcomes
            .into_iter()
            .collect::<Result<Vec<_>, _>>()
            .expect("all deliveries should succeed");

        producer.await.unwrap();

        assert_eq!(receipts.len(), 5);
        assert!(receipts.iter().all(|receipt| receipt.delivered));

        let mut received_ids: Vec<u64> = receipts.iter().map(|receipt| receipt.event_id).collect();
        received_ids.sort_unstable();

        assert_eq!(received_ids, vec![0, 1, 2, 3, 4]);
    }

    #[test]
    fn retry_policy_calculates_backoff() {
        let mut policy = RetryPolicy::default();

        assert_eq!(policy.delay_after(1), Some(Duration::from_millis(200)));
        assert_eq!(policy.delay_after(2), Some(Duration::from_millis(400)));
        assert_eq!(policy.delay_after(3), None);
        assert_eq!(policy.delay_after(0), None);

        policy = RetryPolicy {
            max_attempts: NonZeroU32::new(2).unwrap(),
            base_delay: Duration::from_millis(200),
        };

        assert_eq!(policy.delay_after(1), Some(Duration::from_millis(200)));
        assert_eq!(policy.delay_after(2), None);
        assert_eq!(policy.delay_after(3), None);
        assert_eq!(policy.delay_after(0), None);

        policy = RetryPolicy {
            max_attempts: NonZeroU32::new(34).unwrap(),
            base_delay: Duration::from_millis(200),
        };

        assert_eq!(policy.delay_after(33), None);
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn flaky_delivery_uses_three_attempts() {
        let policy = RetryPolicy::default();
        let mut attempted = Vec::new();
        let event = Event::new(1, "simulation.flaky");
        let start = tokio::time::Instant::now();

        let result =
            deliver_event_with_policy(event, policy, |attempt| attempted.push(attempt)).await;

        assert!(result.is_ok());
        assert_eq!(attempted, vec![1, 2, 3]);
        assert_eq!(start.elapsed(), Duration::from_millis(1500))
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn timed_out_delivery_stops_after_max_attempts() {
        let policy = RetryPolicy::default();
        let mut attempted = Vec::new();
        let event = Event::new(42, "simulation.timeout");
        let start = tokio::time::Instant::now();

        let result =
            deliver_event_with_policy(event, policy, |attempt| attempted.push(attempt)).await;

        assert!(result.is_err());
        assert_eq!(attempted, vec![1, 2, 3]);
        assert_eq!(start.elapsed(), Duration::from_millis(2100));
        assert_eq!(
            result.err().unwrap(),
            DeliveryError::TimedOut { event_id: 42 }
        );
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn worker_continues_after_timeout() {
        let (sender, receiver) = mpsc::channel::<Event>(3);

        let worker = DeliveryWorker::new(receiver);
        let worker_handle = tokio::spawn(async move { worker.run().await });

        let events = vec![
            Event::new(1, "user.created"),
            Event::new(2, "user.updated"),
            Event::new(8, "simulation.flaky"),
            Event::new(10, "simulation.timeout"),
        ];

        let producer = tokio::spawn(async move {
            produce_events("System", events, sender, CancellationToken::default()).await
        });
        let outcomes = worker_handle.await.unwrap().unwrap();

        let queued_count = producer.await.unwrap().unwrap();

        let delivered_count = outcomes.iter().filter(|outcome| outcome.is_ok()).count();
        let failed_count = outcomes.iter().filter(|outcome| outcome.is_err()).count();

        assert_eq!(queued_count, 4);
        assert_eq!(delivered_count, 3);
        assert_eq!(failed_count, 1);

        let mut delivered_ids: Vec<_> = outcomes
            .iter()
            .filter_map(|outcome| outcome.as_ref().ok())
            .map(|receipt| receipt.event_id)
            .collect();
        delivered_ids.sort_unstable();

        assert_eq!(delivered_ids, vec![1, 2, 8]);
    }

    // Prüft nur das Queue-Verhalten, ohne simulierte Fehler-Topics.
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

        assert_eq!(delivery.event.id, 42);
        assert_eq!(delivery.event.topic, "invoice.created");
        assert_eq!(delivery.attempt, 2);
        assert!(retries.is_empty());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cancellation_stops_producer_without_dropping_queued_events() {
        let (sender, mut receiver) = mpsc::channel::<Event>(1);
        sender
            .send(Event::new(1, "user.created"))
            .await
            .expect("channel should accept the first event");

        let shutdown = CancellationToken::new();
        shutdown.cancel();

        let queued_count = produce_events(
            "Test",
            vec![Event::new(2, "user.updated")],
            sender,
            shutdown,
        )
        .await
        .expect("cancellation should stop the producer successfully");

        assert_eq!(queued_count, 0);
        assert!(receiver.is_closed());

        let event = receiver
            .recv()
            .await
            .expect("the queued event should survive cancellation");
        assert_eq!(event.id, 1);
        assert_eq!(event.topic, "user.created");
        assert!(receiver.recv().await.is_none());
    }
}
