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
                println!("[DELIVERED] #{:02}", receipt.event_id())
            }
            Err(error) => {
                summary.failed += 1;
                eprintln!("[FAILED]    {}", error)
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

    #[tokio::test(flavor = "current_thread")]
    async fn collect_results_returns_zero_counts_for_empty_channel() {
        let (sender, receiver) = mpsc::channel::<DeliveryOutcome>(1);
        drop(sender);

        let summary = collect_results(receiver).await;

        assert_eq!(summary.delivered(), 0);
        assert_eq!(summary.failed(), 0);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn collect_results_counts_all_buffered_outcomes_after_sender_closes() {
        let (sender, receiver) = mpsc::channel::<DeliveryOutcome>(5);
        for outcome in [
            Ok(DeliveryReceipt::success(1)),
            Err(DeliveryError::TimedOut { event_id: 2 }),
            Ok(DeliveryReceipt::success(3)),
            Ok(DeliveryReceipt::success(4)),
            Err(DeliveryError::TimedOut { event_id: 5 }),
        ] {
            sender.send(outcome).await.unwrap();
        }
        drop(sender);

        let summary = collect_results(receiver).await;

        assert_eq!(summary.delivered(), 3);
        assert_eq!(summary.failed(), 2);
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn collect_results_counts_success_and_failure() {
        let (sender, receiver) = mpsc::channel::<DeliveryOutcome>(4);

        sender.send(Ok(DeliveryReceipt::success(1))).await.unwrap();
        sender
            .send(Err(DeliveryError::TimedOut { event_id: 2 }))
            .await
            .unwrap();

        drop(sender);

        let summary = collect_results(receiver).await;

        assert_eq!(summary.delivered(), 1);
        assert_eq!(summary.failed(), 1)
    }
}
