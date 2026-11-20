use std::{
    io::ErrorKind,
    sync::{Arc, Mutex},
    time::Duration,
};

use tokio::time::timeout;

use crate::event_index::EventIndex;

use super::*;

#[tokio::test(flavor = "current_thread")]
async fn storage_writes_and_acknowledges() {
    let directory = tempfile::tempdir().expect("failed to create temp directory");
    let path = directory.path().join("events.jsonl");

    let event_index = Arc::new(Mutex::new(EventIndex::default()));

    timeout(Duration::from_secs(10), async {
        let (storage, writer_handle) = StorageWriter::start_writer(&path, event_index)
            .await
            .expect("failed to start storage writer");

        storage
            .append(JournalRecord::Accepted {
                id: 42,
                topic: "invoice.created".to_owned(),
                idempotency_key: None,
            })
            .await
            .expect("first record was not acknowledged");

        // An acknowledgement must already make the record visible on disk.
        let first_content = tokio::fs::read_to_string(&path)
            .await
            .expect("failed to read acknowledged record");
        let first_record: JournalRecord =
            serde_json::from_str(&first_content).expect("acknowledged record is not valid JSON");
        assert_eq!(
            first_record,
            JournalRecord::Accepted {
                id: 42,
                topic: "invoice.created".to_owned(),
                idempotency_key: None
            }
        );

        storage
            .append(JournalRecord::Accepted {
                id: 43,
                topic: "invoice.paid".to_owned(),
                idempotency_key: None,
            })
            .await
            .expect("second record was not acknowledged");

        drop(storage);
        writer_handle.await.expect("storage writer panicked");

        let content = tokio::fs::read_to_string(&path)
            .await
            .expect("failed to read journal");
        assert!(content.ends_with('\n'));
        let records: Vec<JournalRecord> = content
            .lines()
            .map(|line| serde_json::from_str(line).expect("invalid JSONL record"))
            .collect();

        assert_eq!(
            records,
            vec![
                JournalRecord::Accepted {
                    id: 42,
                    topic: "invoice.created".to_owned(),
                    idempotency_key: None
                },
                JournalRecord::Accepted {
                    id: 43,
                    topic: "invoice.paid".to_owned(),
                    idempotency_key: None
                },
            ]
        );
    })
    .await
    .expect("storage acknowledgement test timed out");
}

#[tokio::test(flavor = "current_thread")]
async fn concurrent_storage_handles_write_all_records() {
    let directory = tempfile::tempdir().expect("failed to create temp directory");
    let path = directory.path().join("events.jsonl");

    let event_index = Arc::new(Mutex::new(EventIndex::default()));

    timeout(Duration::from_secs(10), async {
        let (storage, writer_handle) = StorageWriter::start_writer(&path, event_index)
            .await
            .expect("failed to start storage writer");
        let first = storage.clone();
        let second = storage.clone();

        let first_task = tokio::spawn(async move {
            for id in 1..=10 {
                first
                    .append(JournalRecord::Accepted {
                        id,
                        topic: "invoice.created".to_owned(),
                        idempotency_key: None,
                    })
                    .await
                    .expect("first caller's record was not acknowledged");
            }
        });
        let second_task = tokio::spawn(async move {
            for id in 11..=20 {
                second
                    .append(JournalRecord::Accepted {
                        id,
                        topic: "invoice.paid".to_owned(),
                        idempotency_key: None,
                    })
                    .await
                    .expect("second caller's record was not acknowledged");
            }
        });

        let (first_result, second_result) = tokio::join!(first_task, second_task);
        first_result.expect("first caller task panicked");
        second_result.expect("second caller task panicked");
        drop(storage);
        writer_handle.await.expect("storage writer panicked");

        let content = tokio::fs::read_to_string(&path)
            .await
            .expect("failed to read journal");
        assert!(content.ends_with('\n'));
        let records: Vec<JournalRecord> = content
            .lines()
            .map(|line| serde_json::from_str(line).expect("invalid JSONL record"))
            .collect();
        assert_eq!(records.len(), 20);

        let ids: Vec<u64> = records
            .iter()
            .map(|record| {
                let JournalRecord::Accepted {
                    id,
                    topic,
                    idempotency_key: None,
                } = record
                else {
                    panic!("unexpected terminal record in accepted-event journal");
                };
                let expected_topic = if *id <= 10 {
                    "invoice.created"
                } else {
                    "invoice.paid"
                };
                assert_eq!(topic, expected_topic);
                *id
            })
            .collect();
        let mut sorted_ids = ids.clone();
        sorted_ids.sort_unstable();
        assert_eq!(sorted_ids, (1..=20).collect::<Vec<u64>>());

        // Each caller preserves its own order; interleaving is unrestricted.
        let first_ids: Vec<u64> = ids.iter().copied().filter(|id| *id <= 10).collect();
        let second_ids: Vec<u64> = ids.iter().copied().filter(|id| *id > 10).collect();
        assert_eq!(first_ids, (1..=10).collect::<Vec<u64>>());
        assert_eq!(second_ids, (11..=20).collect::<Vec<u64>>());
    })
    .await
    .expect("concurrent storage test timed out");
}

#[tokio::test(flavor = "current_thread")]
async fn storage_reports_open_failure() {
    let directory = tempfile::tempdir().expect("failed to create temp directory");
    let path = directory.path().join("missing").join("events.jsonl");

    let event_index = Arc::new(Mutex::new(EventIndex::default()));

    let result = timeout(
        Duration::from_secs(10),
        StorageWriter::start_writer(&path, event_index),
    )
    .await
    .expect("opening the journal did not finish");

    match result {
        Err(error) => assert_eq!(error.kind(), ErrorKind::NotFound),
        Ok((storage, writer_handle)) => {
            drop(storage);
            timeout(Duration::from_secs(10), writer_handle)
                .await
                .expect("unexpected storage writer did not stop")
                .expect("unexpected storage writer panicked");
            panic!("storage writer unexpectedly started with a missing parent directory");
        }
    }
}
