#[cfg(test)]
mod tests;

use tokio::sync::mpsc;

use crate::event::TracedEvent;

pub(crate) struct Dispatcher {
    receiver: mpsc::Receiver<TracedEvent>,
    worker_senders: Vec<mpsc::Sender<TracedEvent>>,
}

impl Dispatcher {
    pub(crate) fn new(
        receiver: mpsc::Receiver<TracedEvent>,
        worker_senders: Vec<mpsc::Sender<TracedEvent>>,
    ) -> Self {
        assert!(!worker_senders.is_empty());

        Self {
            receiver,
            worker_senders,
        }
    }

    pub(crate) async fn run(mut self) -> Result<usize, mpsc::error::SendError<TracedEvent>> {
        let mut forwarded_count = 0usize;
        let worker_count = self.worker_senders.len();

        while let Some(traced_event) = self.receiver.recv().await {
            let target_index = forwarded_count % worker_count;
            let event_id = traced_event.event.id();
            self.worker_senders[target_index].send(traced_event).await?;
            tracing::debug!(event_id, worker_index = target_index, "event forwarded");
            forwarded_count += 1;
        }

        Ok(forwarded_count)
    }
}
