use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::event::Event;

pub(crate) async fn produce_events(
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
                println!("[STOPPED]   Producer: {source}");
                break;
            }

            reservation = sender.reserve() => {
                match reservation {
                    Ok(permit) => {
                        if shutdown.is_cancelled() {
                            println!("[STOPPED]   Producer: {source}");
                            break;
                        }

                        let event_id = event.id();
                        permit.send(event);
                        processed_events += 1;

                        println!("[QUEUED]    #{event_id:02} | source: {source}");
                    },
                    Err(_) => return Err(mpsc::error::SendError(event)),
                }
            }
        }
    }
    Ok(processed_events)
}

#[cfg(test)]
mod tests {
    use tokio::sync::mpsc;
    use tokio_util::sync::CancellationToken;

    use crate::{event::Event, producer::produce_events};

    #[tokio::test(flavor = "current_thread")]
    async fn producer_returns_unsent_event_when_receiver_is_closed() {
        let (sender, receiver) = mpsc::channel::<Event>(1);
        drop(receiver);

        let error = produce_events(
            "Test",
            vec![Event::new(42, "invoice.created")],
            sender,
            CancellationToken::new(),
        )
        .await
        .unwrap_err();

        assert_eq!(error.0.id(), 42);
        assert_eq!(error.0.topic(), "invoice.created");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cancellation_takes_priority_over_available_channel_capacity() {
        let (sender, mut receiver) = mpsc::channel::<Event>(1);
        let shutdown = CancellationToken::new();
        shutdown.cancel();

        let queued = produce_events(
            "Test",
            vec![Event::new(1, "user.created")],
            sender,
            shutdown,
        )
        .await
        .unwrap();

        assert_eq!(queued, 0);
        assert!(receiver.is_closed());
        assert!(receiver.recv().await.is_none());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cancellation_interrupts_blocked_producer_and_preserves_accepted_event() {
        let (sender, mut receiver) = mpsc::channel::<Event>(1);
        let shutdown = CancellationToken::new();
        let production = produce_events(
            "Test",
            vec![Event::new(1, "user.created"), Event::new(2, "user.updated")],
            sender,
            shutdown.clone(),
        );
        tokio::pin!(production);

        assert!(futures_util::poll!(&mut production).is_pending());
        shutdown.cancel();

        assert_eq!(production.await.unwrap(), 1);
        let accepted = receiver.recv().await.unwrap();
        assert_eq!(accepted.id(), 1);
        assert_eq!(accepted.topic(), "user.created");
        assert!(receiver.is_closed());
        assert!(receiver.recv().await.is_none());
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
            received_ids.push(event.id());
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
        assert_eq!(event.id(), 1);
        assert_eq!(event.topic(), "user.created");
        assert!(receiver.recv().await.is_none());
    }
}
