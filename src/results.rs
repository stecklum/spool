use tokio::sync::mpsc;

use crate::delivery::DeliveryOutcome;

#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct DeliverySummary {
    delivered: usize,
    failed: usize,
}

impl DeliverySummary {
    pub(crate) fn delivered(&self) -> usize {
        self.delivered
    }

    pub(crate) fn failed(&self) -> usize {
        self.failed
    }
}

pub(crate) async fn collect_results(
    mut receiver: mpsc::Receiver<DeliveryOutcome>,
) -> DeliverySummary {
    let mut summary = DeliverySummary::default();

    while let Some(outcome) = receiver.recv().await {
        match outcome {
            Ok(receipt) => {
                summary.delivered += 1;
                println!("Successfully delivered Event #{}", receipt.event_id())
            }
            Err(error) => {
                summary.failed += 1;
                eprintln!("Error delivering Event: {}", error)
            }
        }
    }

    summary
}

#[cfg(test)]
mod tests {
    use tokio::sync::mpsc;

    use crate::{
        delivery::{DeliveryError, DeliveryOutcome},
        event::DeliveryReceipt,
        results::collect_results,
    };

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn collect_results_counts_success_and_failure() {
        let (sender, receiver) = mpsc::channel::<DeliveryOutcome>(4);

        sender.send(Ok(DeliveryReceipt::success(1))).await.unwrap();
        sender
            .send(Err(DeliveryError::Rejected { event_id: 2 }))
            .await
            .unwrap();

        drop(sender);

        let summary = collect_results(receiver).await;

        assert_eq!(summary.delivered(), 1);
        assert_eq!(summary.failed(), 1)
    }
}
