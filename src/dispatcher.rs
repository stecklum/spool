use tokio::sync::mpsc;

use crate::event::Event;

pub(crate) struct Dispatcher {
    receiver: mpsc::Receiver<Event>,
    worker_senders: Vec<mpsc::Sender<Event>>,
}

impl Dispatcher {
    pub(crate) fn new(
        receiver: mpsc::Receiver<Event>,
        worker_senders: Vec<mpsc::Sender<Event>>,
    ) -> Self {
        assert!(!worker_senders.is_empty());

        Self {
            receiver,
            worker_senders,
        }
    }

    pub(crate) async fn run(mut self) -> Result<usize, mpsc::error::SendError<Event>> {
        let mut forwarded_count = 0usize;
        let worker_count = self.worker_senders.len();

        while let Some(event) = self.receiver.recv().await {
            let target_index = forwarded_count % worker_count;
            let event_id = event.id();
            self.worker_senders[target_index].send(event).await?;
            tracing::debug!(event_id, worker_index = target_index, "event forwarded");
            forwarded_count += 1;
        }

        Ok(forwarded_count)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "current_thread")]
    async fn dispatcher_closes_workers_when_no_events_are_queued() {
        let (sender, receiver) = mpsc::channel::<Event>(1);
        let (worker_sender, mut worker_receiver) = mpsc::channel::<Event>(1);
        drop(sender);

        let dispatcher = Dispatcher::new(receiver, vec![worker_sender]);

        assert_eq!(dispatcher.run().await.unwrap(), 0);
        assert!(worker_receiver.is_closed());
        assert!(worker_receiver.recv().await.is_none());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn dispatcher_returns_unsent_event_when_target_worker_is_closed() {
        let (sender, receiver) = mpsc::channel::<Event>(3);
        let (first_sender, mut first_receiver) = mpsc::channel::<Event>(2);
        let (second_sender, second_receiver) = mpsc::channel::<Event>(2);
        for id in 1..=3 {
            sender.send(Event::new(id, "user.updated")).await.unwrap();
        }
        drop(sender);
        drop(second_receiver);

        let dispatcher = Dispatcher::new(receiver, vec![first_sender, second_sender]);
        let error = dispatcher.run().await.unwrap_err();

        assert_eq!(error.0.id(), 2);
        assert_eq!(error.0.topic(), "user.updated");
        assert_eq!(first_receiver.recv().await.unwrap().id(), 1);
        assert!(first_receiver.is_closed());
        assert!(first_receiver.recv().await.is_none());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn dispatcher_waits_for_full_worker_without_skipping_events() {
        let (sender, receiver) = mpsc::channel::<Event>(3);
        let (first_sender, mut first_receiver) = mpsc::channel::<Event>(1);
        let (second_sender, mut second_receiver) = mpsc::channel::<Event>(1);
        first_sender
            .send(Event::new(0, "user.created"))
            .await
            .unwrap();
        for id in 1..=3 {
            sender.send(Event::new(id, "user.updated")).await.unwrap();
        }
        drop(sender);

        let dispatcher = Dispatcher::new(receiver, vec![first_sender, second_sender]);
        let dispatch = dispatcher.run();
        tokio::pin!(dispatch);

        assert!(futures_util::poll!(&mut dispatch).is_pending());
        assert!(matches!(
            second_receiver.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
        assert_eq!(first_receiver.recv().await.unwrap().id(), 0);

        assert!(futures_util::poll!(&mut dispatch).is_pending());
        assert_eq!(first_receiver.recv().await.unwrap().id(), 1);
        assert_eq!(second_receiver.recv().await.unwrap().id(), 2);

        assert_eq!(dispatch.await.unwrap(), 3);
        assert_eq!(first_receiver.recv().await.unwrap().id(), 3);
        assert!(first_receiver.recv().await.is_none());
        assert!(second_receiver.recv().await.is_none());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn dispatcher_distributes_events_round_robin() {
        let (sender, receiver) = mpsc::channel::<Event>(6);
        let (worker_1_sender, worker_1_receiver) = mpsc::channel::<Event>(2);
        let (worker_2_sender, worker_2_receiver) = mpsc::channel::<Event>(2);
        let (worker_3_sender, worker_3_receiver) = mpsc::channel::<Event>(2);

        for id in 1..=6 {
            sender.send(Event::new(id, "user.created")).await.unwrap();
        }
        drop(sender);

        let dispatcher = Dispatcher::new(
            receiver,
            vec![worker_1_sender, worker_2_sender, worker_3_sender],
        );

        let forwarded_count = dispatcher.run().await.expect("dispatch should succeed");
        assert_eq!(forwarded_count, 6);

        for (mut receiver, expected_ids) in [
            (worker_1_receiver, [1, 4]),
            (worker_2_receiver, [2, 5]),
            (worker_3_receiver, [3, 6]),
        ] {
            let mut received_ids = Vec::new();
            while let Some(event) = receiver.recv().await {
                received_ids.push(event.id());
            }

            assert_eq!(received_ids, expected_ids);
            assert!(receiver.is_closed());
        }
    }
}
