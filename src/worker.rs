#[cfg(test)]
mod tests;

use std::{collections::HashMap, sync::Arc};

use futures_util::StreamExt;
use tokio::{
    sync::mpsc,
    task::{JoinError, JoinSet},
};
use tokio_util::time::{DelayQueue, delay_queue::Expired};
use tracing::Instrument;
use tracing_opentelemetry::OpenTelemetrySpanExt;

use crate::{
    delivery::{DeliveryError, DeliveryOutcome, attempt_with_timeout},
    event::{DeliveryReceipt, TracedEvent},
    journal::JournalRecord,
    metrics::{ErrorClass, SpoolMetrics},
    retry::{
        RetryPolicy, RetrySchedule, RetryTimeError, current_unix_ms, deadline_unix_ms,
        remaining_delay,
    },
    storage::{StorageError, StorageHandle},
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
    Storage(StorageError),
    Time(RetryTimeError),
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
            WorkerError::Storage(error) => write!(f, "failed to persist retry: {error}"),
            WorkerError::Time(error) => write!(f, "failed to calculate retry time: {error}"),
        }
    }
}

#[derive(Debug)]
struct ScheduledDelivery {
    traced_event: TracedEvent,
    attempt: u32,
}

type AttemptOutcome = (ScheduledDelivery, Result<DeliveryReceipt, DeliveryError>);

pub(crate) struct DeliveryWorker {
    receiver: mpsc::Receiver<TracedEvent>,
    results_sender: mpsc::Sender<DeliveryOutcome>,
    limits: WorkerLimits,
    transport: Arc<dyn DeliveryTransport>,
    storage: StorageHandle,
    recovered_retries: Arc<HashMap<u64, RetrySchedule>>,
    metrics: Arc<SpoolMetrics>,
}

impl DeliveryWorker {
    pub(crate) fn new(
        receiver: mpsc::Receiver<TracedEvent>,
        results_sender: mpsc::Sender<DeliveryOutcome>,
        limits: WorkerLimits,
        transport: Arc<dyn DeliveryTransport>,
        storage: StorageHandle,
        recovered_retries: Arc<HashMap<u64, RetrySchedule>>,
        metrics: Arc<SpoolMetrics>,
    ) -> Self {
        Self {
            receiver,
            results_sender,
            limits,
            transport,
            storage,
            recovered_retries,
            metrics,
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
                    self.handle_completed(completed, policy, &mut retries).await?
                }

                // Ein geplanter Retry ist fällig und es ist ein Task-Platz frei.
                expired = retries.next(),
                    if !retries.is_empty()
                        && tasks.len() < self.limits.max_concurrent => {
                    self.handle_expired(expired, &mut tasks);
                }

                // Nur neue Events zählen zusätzlich zum Worker-Gesamtbestand.
                event = self.receiver.recv(),
                    if !channel_closed
                        && tasks.len() < self.limits.max_concurrent
                        && tasks.len() + retries.len() < self.limits.max_tracked => {
                    self.handle_new(event, &mut channel_closed, &mut tasks, &mut retries)?
                }
            }
        }

        Ok(())
    }

    async fn handle_completed(
        &self,
        completed: Option<Result<AttemptOutcome, JoinError>>,
        policy: RetryPolicy,
        retries: &mut DelayQueue<ScheduledDelivery>,
    ) -> Result<(), WorkerError> {
        if let Some(join_result) = completed {
            let (delivery, attempt_result) = join_result.map_err(WorkerError::TaskJoin)?;

            let final_outcome: Option<DeliveryOutcome> = match attempt_result {
                Ok(receipt) => Some(Ok(receipt)),

                Err(error) => {
                    if error.is_retryable()
                        && let Some(delay) = policy.delay_after(delivery.attempt)
                    {
                        let event_id = delivery.traced_event.event.id();
                        let backoff_ms = delay.as_secs_f64() * 1000.0;
                        let now_unix_ms = current_unix_ms().map_err(WorkerError::Time)?;
                        let due_at_unix_ms =
                            deadline_unix_ms(now_unix_ms, delay).map_err(WorkerError::Time)?;
                        let next_attempt = delivery.attempt + 1;
                        self.storage
                            .append(JournalRecord::RetryScheduled {
                                id: delivery.traced_event.event.id(),
                                next_attempt,
                                due_at_unix_ms,
                            })
                            .await
                            .map_err(WorkerError::Storage)?;

                        // Journal I/O consumes part (or all) of the original backoff.
                        let delay = remaining_delay(
                            due_at_unix_ms,
                            current_unix_ms().map_err(WorkerError::Time)?,
                        );
                        let next_delivery = ScheduledDelivery {
                            traced_event: delivery.traced_event,
                            attempt: next_attempt,
                        };
                        retries.insert(next_delivery, delay);
                        tracing::debug!(
                            event_id,
                            next_attempt,
                            backoff_ms,
                            remaining_delay_ms = delay.as_secs_f64() * 1000.0,
                            due_at_unix_ms,
                            "retry scheduled"
                        );
                        self.metrics.record_retry();
                        None
                    } else {
                        Some(Err(error))
                    }
                }
            };

            if let Some(outcome) = final_outcome {
                self.results_sender
                    .send(outcome)
                    .await
                    .map_err(|_| WorkerError::ResultsChannelClosed)?
            }
        }

        Ok(())
    }

    fn handle_expired(
        &self,
        expired: Option<Expired<ScheduledDelivery>>,
        tasks: &mut JoinSet<AttemptOutcome>,
    ) {
        if let Some(expired) = expired {
            let delivery = expired.into_inner();
            spawn_attempt(
                tasks,
                delivery,
                Arc::clone(&self.transport),
                Arc::clone(&self.metrics),
            );
        }
    }

    fn handle_new(
        &self,
        event: Option<TracedEvent>,
        channel_closed: &mut bool,
        tasks: &mut JoinSet<AttemptOutcome>,
        retries: &mut DelayQueue<ScheduledDelivery>,
    ) -> Result<(), WorkerError> {
        match event {
            Some(traced_event) => {
                if let Some(schedule) = self.recovered_retries.get(&traced_event.event.id()) {
                    let delay = remaining_delay(
                        schedule.due_at_unix_ms,
                        current_unix_ms().map_err(WorkerError::Time)?,
                    );
                    retries.insert(
                        ScheduledDelivery {
                            traced_event,
                            attempt: schedule.next_attempt,
                        },
                        delay,
                    );
                } else {
                    spawn_attempt(
                        tasks,
                        ScheduledDelivery {
                            traced_event,
                            attempt: 1,
                        },
                        Arc::clone(&self.transport),
                        Arc::clone(&self.metrics),
                    );
                }
            }
            None => {
                *channel_closed = true;
            }
        }

        Ok(())
    }
}

fn spawn_attempt(
    tasks: &mut JoinSet<AttemptOutcome>,
    delivery: ScheduledDelivery,
    transport: Arc<dyn DeliveryTransport>,
    metrics: Arc<SpoolMetrics>,
) {
    let span = tracing::info_span!(
        "delivery_attempt",
        event_id = delivery.traced_event.event.id(),
        attempt = delivery.attempt
    );

    let _ = span.set_parent(delivery.traced_event.context.clone());

    tasks.spawn(
        async move {
            metrics.record_attempt();
            tracing::debug!("delivery attempt started");

            let started = std::time::Instant::now();
            let result =
                attempt_with_timeout(transport.as_ref(), &delivery.traced_event.event).await;
            let elapsed = started.elapsed().as_secs_f64();
            let elapsed_ms = elapsed * 1000.0;

            match &result {
                Ok(_) => metrics.record_attempt_duration(
                    elapsed,
                    crate::metrics::Outcome::Delivered,
                    None,
                ),
                Err(error) => metrics.record_attempt_duration(
                    elapsed,
                    crate::metrics::Outcome::Failed,
                    Some(ErrorClass::from_error(error)),
                ),
            };

            match &result {
                Ok(_) => {
                    tracing::debug!(
                        elapsed_ms,
                        outcome = "delivered",
                        "delivery attempt completed"
                    );
                }
                Err(error) if error.is_retryable() => {
                    tracing::warn!(elapsed_ms, error = %error, "delivery attempt failed");
                }
                Err(error) => {
                    tracing::debug!(elapsed_ms, error = %error, "delivery attempt rejected")
                }
            }

            (delivery, result)
        }
        .instrument(span),
    );
}
