use std::time::Duration;

use tokio::time::{sleep, timeout};

use crate::event::{DeliveryReceipt, Event};

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum DeliveryError {
    Rejected { event_id: u64 },
    Unavailable { event_id: u64 },
    TimedOut { event_id: u64 },
}

impl DeliveryError {
    pub(crate) fn is_retryable(&self) -> bool {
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

const ATTEMPT_TIMEOUT: Duration = Duration::from_millis(500);

async fn attempt_delivery(event: &Event, attempt: u32) -> Result<DeliveryReceipt, DeliveryError> {
    println!(
        "Delivering event #{} [{}], attempt: {}",
        event.id(),
        event.topic(),
        attempt
    );

    let simulated_delay = if event.topic() == "simulation.timeout" {
        Duration::from_secs(2)
    } else {
        Duration::from_millis(300)
    };
    sleep(simulated_delay).await;

    if event.topic() == "simulation.reject" {
        return Err(DeliveryError::Rejected {
            event_id: event.id(),
        });
    }

    if event.topic() == "simulation.flaky" && attempt < 3 {
        return Err(DeliveryError::Unavailable {
            event_id: event.id(),
        });
    }

    if event.topic() == "simulation.unavailable" {
        return Err(DeliveryError::Unavailable {
            event_id: event.id(),
        });
    }

    println!("Event #{} delivered", event.id());

    Ok(DeliveryReceipt::success(event.id()))
}

pub(crate) async fn attempt_with_timeout(
    event: &Event,
    attempt: u32,
) -> Result<DeliveryReceipt, DeliveryError> {
    timeout(ATTEMPT_TIMEOUT, attempt_delivery(event, attempt))
        .await
        .map_err(|_| DeliveryError::TimedOut {
            event_id: (event.id()),
        })
        .and_then(|result| result)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use crate::{
        delivery::{DeliveryError, attempt_delivery, attempt_with_timeout},
        event::{DeliveryReceipt, Event},
        retry::RetryPolicy,
    };

    async fn deliver_event(event: Event) -> Result<DeliveryReceipt, DeliveryError> {
        use crate::retry::RetryPolicy;

        deliver_event_with_policy(event, RetryPolicy::default(), |_| {}).await
    }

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
                        use tokio::time::sleep;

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

    #[tokio::test(flavor = "current_thread")]
    async fn flaky_delivery_succeeds_after_retries() {
        let event = Event::new(42, "simulation.flaky");

        for attempt in 1..=2 {
            assert_eq!(
                attempt_delivery(&event, attempt).await,
                Err(DeliveryError::Unavailable { event_id: 42 })
            );
        }

        let expected_receipt = DeliveryReceipt::success(event.id());

        assert_eq!(attempt_delivery(&event, 3).await, Ok(expected_receipt));

        let receipt = deliver_event(event)
            .await
            .expect("flaky delivery should eventually succeed");

        assert_eq!(receipt.event_id(), 42);
        assert!(receipt.is_delivered());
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
    async fn delivers_event_successfully() {
        let event_id = 42;

        let event = Event::new(event_id, "test.started");

        let receipt = deliver_event(event).await.expect("delivery should succeed");

        assert_eq!(receipt.event_id(), event_id);
        assert!(receipt.is_delivered());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn delivers_multiple_events_concurrently() {
        let user_created = Event::new(1, "user.created");
        let invoice_created = Event::new(2, "invoice.created");
        let payment_received = Event::new(3, "payment.received");

        let (user_created_receipt, invoice_created_receipt, payment_received_receipt) = tokio::join!(
            deliver_event(user_created),
            deliver_event(invoice_created),
            deliver_event(payment_received),
        );

        assert_eq!(
            user_created_receipt.expect("user event delivery should succeed"),
            DeliveryReceipt::success(1)
        );
        assert_eq!(
            invoice_created_receipt.expect("invoice event delivery should succeed"),
            DeliveryReceipt::success(2)
        );
        assert_eq!(
            payment_received_receipt.expect("payment event delivery should succeed"),
            DeliveryReceipt::success(3)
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
                DeliveryReceipt::success(1),
                DeliveryReceipt::success(2),
                DeliveryReceipt::success(3),
            ]
        );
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
}
