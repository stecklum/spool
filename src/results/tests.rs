use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use opentelemetry::global;
use tokio::{sync::mpsc, time::timeout};

use crate::{
    delivery::{DeliveryError, DeliveryOutcome},
    event::DeliveryReceipt,
    event_index::EventIndex,
    journal::{JournalRecord, recover},
    metrics::SpoolMetrics,
    results::{CollectorError, DeliverySummary, ResultsCollector},
    storage::{StorageError, StorageWriter},
};

async fn collect_with_storage(receiver: mpsc::Receiver<DeliveryOutcome>) -> DeliverySummary {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("events.jsonl");

    let event_index = Arc::new(Mutex::new(EventIndex::default()));

    timeout(Duration::from_secs(10), async {
        let (storage, writer_handle) = StorageWriter::start_writer(&path, event_index)
            .await
            .unwrap();

        let results_collector = ResultsCollector::new(
            receiver,
            storage,
            Arc::new(SpoolMetrics::new(&global::meter("spool"))),
        );

        let result = results_collector.collect_results().await;
        writer_handle.await.expect("storage writer panicked");
        result.expect("collector failed to persist results")
    })
    .await
    .expect("collector or storage writer did not finish")
}

#[tokio::test(flavor = "current_thread")]
async fn collect_results_returns_zero_counts_for_empty_channel() {
    let (sender, receiver) = mpsc::channel::<DeliveryOutcome>(1);
    drop(sender);

    let summary = collect_with_storage(receiver).await;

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

    let summary = collect_with_storage(receiver).await;

    assert_eq!(summary.delivered(), 3);
    assert_eq!(summary.failed(), 2);
}

#[tokio::test(flavor = "current_thread")]
async fn collect_results_counts_success_and_failure() {
    let (sender, receiver) = mpsc::channel::<DeliveryOutcome>(4);

    sender.send(Ok(DeliveryReceipt::success(1))).await.unwrap();
    sender
        .send(Err(DeliveryError::TimedOut { event_id: 2 }))
        .await
        .unwrap();

    drop(sender);

    let summary = collect_with_storage(receiver).await;

    assert_eq!(summary.delivered(), 1);
    assert_eq!(summary.failed(), 1)
}

#[tokio::test(flavor = "current_thread")]
async fn collector_persists_final_results() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("events.jsonl");

    let event_index = Arc::new(Mutex::new(EventIndex::default()));

    timeout(Duration::from_secs(10), async {
        let (storage, writer_handle) = StorageWriter::start_writer(&path, event_index)
            .await
            .unwrap();
        let accepted = [(7, "invoice.created"), (2, "payment.received")];
        for (id, topic) in accepted {
            // Accepted records precede the final outcomes, just as in the API.
            storage
                .append(JournalRecord::Accepted {
                    id,
                    topic: topic.to_owned(),
                    idempotency_key: None,
                })
                .await
                .unwrap();
        }

        let (sender, receiver) = mpsc::channel::<DeliveryOutcome>(2);

        let results_collector = ResultsCollector::new(
            receiver,
            storage,
            Arc::new(SpoolMetrics::new(&global::meter("spool"))),
        );

        let collector_handle = tokio::spawn(results_collector.collect_results());
        sender.send(Ok(DeliveryReceipt::success(7))).await.unwrap();
        sender
            .send(Err(DeliveryError::Rejected {
                event_id: 2,
                status: 400,
            }))
            .await
            .unwrap();
        drop(sender);

        let collector_result = collector_handle.await;
        let writer_result = writer_handle.await;
        let summary = collector_result.unwrap().unwrap();
        writer_result.unwrap();

        assert_eq!(summary.delivered(), 1);
        assert_eq!(summary.failed(), 1);
        let content = tokio::fs::read_to_string(&path).await.unwrap();
        assert!(content.ends_with('\n'));
        let records: Vec<JournalRecord> = content
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        let mut expected: Vec<_> = accepted
            .into_iter()
            .map(|(id, topic)| JournalRecord::Accepted {
                id,
                topic: topic.to_owned(),
                idempotency_key: None,
            })
            .collect();
        expected.push(JournalRecord::Delivered { id: 7 });
        expected.push(JournalRecord::Failed { id: 2 });
        assert_eq!(records, expected);

        let recovered = recover(&path).await.unwrap();
        assert!(recovered.events.is_empty());
        assert_eq!(recovered.next_id, 8);
    })
    .await
    .expect("collector persistence test timed out");
}

#[tokio::test(flavor = "current_thread")]
async fn collector_returns_storage_error_when_writer_stops() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("events.jsonl");

    let event_index = Arc::new(Mutex::new(EventIndex::default()));

    let (storage, writer_handle) = StorageWriter::start_writer(&path, event_index)
        .await
        .unwrap();
    writer_handle.abort();
    assert!(writer_handle.await.unwrap_err().is_cancelled());

    let (sender, receiver) = mpsc::channel::<DeliveryOutcome>(2);
    sender.send(Ok(DeliveryReceipt::success(7))).await.unwrap();
    sender
        .send(Err(DeliveryError::TimedOut { event_id: 2 }))
        .await
        .unwrap();

    let results_collector = ResultsCollector::new(
        receiver,
        storage,
        Arc::new(SpoolMetrics::new(&global::meter("spool"))),
    );

    // Keep the sender open: a storage error must stop the collector immediately.
    let result = timeout(Duration::from_secs(10), results_collector.collect_results())
        .await
        .expect("collector ignored the storage error");

    assert!(matches!(
        result,
        Err(CollectorError::Storage(StorageError::WriterStopped))
    ));
    assert!(sender.is_closed());
    assert!(tokio::fs::read(&path).await.unwrap().is_empty());
}
