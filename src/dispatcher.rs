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
            self.worker_senders[target_index].send(event).await?;
            forwarded_count += 1;
        }

        Ok(forwarded_count)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
