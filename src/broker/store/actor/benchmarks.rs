use std::{
    collections::HashSet,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use rusqlite::Connection;
use serde_json::json;
use tokio::{sync::Barrier, task::JoinSet, time::timeout};

use crate::broker::{
    benchmark_support::{self as bench, Measurements, WARMUP},
    delivery::DeliveryId,
    message::{MessageId, NewMessage},
};

use super::*;

const PAYLOAD: usize = 1_024;
const NAMESPACE: &str = "benchmark";
const WATCHDOG: Duration = Duration::from_secs(120);

async fn setup(path: &Path) -> (MessageStoreHandle, MessageStoreWorker, EntityName) {
    let (store, worker) = start_message_store(path.into()).await.unwrap();
    let namespace = provision(&store).await;
    (store, worker, namespace)
}

async fn provision(store: &MessageStoreHandle) -> EntityName {
    let namespace: EntityName = NAMESPACE.parse().unwrap();
    store.create_namespace(namespace.clone()).await.unwrap();
    for name in ["jobs", "warmup"] {
        store
            .create_entity(EntityKey::new(namespace.clone(), bench::queue(name)))
            .await
            .unwrap();
    }
    namespace
}

async fn warmup(store: &MessageStoreHandle, ns: &EntityName, target: &str, drain: bool) {
    let message = bench::message(bench::queue(target), PAYLOAD);
    for _ in 0..WARMUP {
        bench::created(store.publish(ns.clone(), message.clone()).await.unwrap());
    }
    if drain {
        let deliveries = store
            .receive_batch(
                ConsumerAccess::Trusted,
                ns.clone(),
                DeliveryTarget::Queue(target.parse().unwrap()),
                WARMUP,
            )
            .await
            .unwrap();
        assert_eq!(deliveries.len(), WARMUP);
        for delivery in deliveries {
            store
                .complete(ConsumerAccess::Trusted, bench::settlement(ns, &delivery))
                .await
                .unwrap();
        }
    }
}

async fn produce(
    store: MessageStoreHandle,
    ns: EntityName,
    message: NewMessage,
    count: usize,
    start: Arc<Barrier>,
) -> (Measurements, Vec<MessageId>, Instant) {
    let inputs = vec![message; count];
    let mut latencies = Vec::with_capacity(count);
    let mut ids = Vec::with_capacity(count);
    start.wait().await;
    start.wait().await;
    for input in inputs {
        let namespace = ns.clone();
        let before = Instant::now();
        let receipt = bench::created(store.publish(namespace, input).await.unwrap());
        latencies.push(before.elapsed());
        assert_eq!(receipt.delivery_count(), 1);
        ids.push(receipt.message_id());
    }
    (
        Measurements {
            latencies,
            messages: count,
            deliveries: count,
        },
        ids,
        Instant::now(),
    )
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "manual actor performance benchmark"]
async fn benchmark_actor_publish_concurrency() {
    for producers in [1, 4, 16, 32, 64] {
        measure_actor_publish(producers, false, "actor-publish-concurrency").await;
    }
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "manual actor group commit benchmark"]
async fn benchmark_actor_publish_group_commit() {
    for producers in [1, 4, 16, 32, 64] {
        for grouped in [false, true] {
            measure_actor_publish(producers, grouped, "actor-publish-group-commit").await;
        }
    }
}

async fn measure_actor_publish(producers: usize, grouped: bool, scenario: &str) {
    let count = 12_800;
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("spool.db");
    let (store, worker, ns, histogram) = if grouped {
        let (store, worker, histogram) = group_commit::start_grouped_message_store(path.clone())
            .await
            .unwrap();
        let ns = provision(&store).await;
        (store, worker, ns, Some(histogram))
    } else {
        let (store, worker, ns) = setup(&path).await;
        (store, worker, ns, None)
    };
    warmup(&store, &ns, "jobs", false).await;
    let warmup_histogram = histogram.as_ref().map(|counts| *counts.lock().unwrap());
    let barrier = Arc::new(Barrier::new(producers + 1));
    let message = bench::message(bench::queue("jobs"), PAYLOAD);
    let mut tasks = JoinSet::new();
    for _ in 0..producers {
        tasks.spawn(produce(
            store.clone(),
            ns.clone(),
            message.clone(),
            count / producers,
            barrier.clone(),
        ));
    }
    let (started, results) = timeout(WATCHDOG, async {
        barrier.wait().await;
        let started = Instant::now();
        barrier.wait().await;
        let mut results = Vec::with_capacity(producers);
        while let Some(result) = tasks.join_next().await {
            results.push(result.unwrap());
        }
        (started, results)
    })
    .await
    .expect("actor publish benchmark exceeded watchdog");

    let mut merged = Measurements::default();
    let mut ids = HashSet::with_capacity(count);
    let mut last = started;
    for (samples, messages, finished) in results {
        merged.merge(samples);
        ids.extend(messages);
        last = last.max(finished);
    }
    assert_eq!(ids.len(), count);
    drop(store);
    timeout(WATCHDOG, worker.join()).await.unwrap().unwrap();
    let connection = Connection::open(path).unwrap();
    assert_eq!(
        bench::database_counts(&connection, "jobs"),
        [count + WARMUP, count + WARMUP, 0, 0, 0]
    );
    let mut result = merged.summary(last.duration_since(started));
    let mut configuration = json!({
        "producers": producers, "channelCapacity": STORE_CHANNEL_CAPACITY, "payloadBytes": PAYLOAD,
        "warmupOperations": WARMUP, "measuredOperations": count
    });
    if scenario == "actor-publish-group-commit" {
        configuration["mode"] = json!(if grouped { "grouped" } else { "single" });
        let sizes = if let (Some(counts), Some(warmup)) = (histogram, warmup_histogram) {
            counts
                .lock()
                .unwrap()
                .iter()
                .zip(warmup)
                .enumerate()
                .filter(|(_, (total, warmup))| **total > *warmup)
                .map(|(size, (total, warmup))| (size, total - warmup))
                .collect::<std::collections::BTreeMap<_, _>>()
        } else {
            std::collections::BTreeMap::from([(1, count)])
        };
        assert_eq!(
            sizes
                .iter()
                .map(|(size, groups)| size * groups)
                .sum::<usize>(),
            count
        );
        result["publishTransactions"] = json!(sizes.values().sum::<usize>());
        result["groupSize"] = json!(sizes);
    }
    bench::report(scenario, configuration, result);
}

struct Consumed {
    receive: Measurements,
    empty_polls: Vec<Duration>,
    complete: Measurements,
    deliveries: Vec<(DeliveryId, MessageId)>,
    last_complete: Option<Instant>,
}

async fn consume(
    store: MessageStoreHandle,
    ns: EntityName,
    batch: usize,
    count: usize,
    completed: Arc<AtomicUsize>,
    start: Arc<Barrier>,
) -> Consumed {
    let mut output = Consumed {
        receive: Measurements::default(),
        empty_polls: vec![],
        complete: Measurements::default(),
        deliveries: Vec::with_capacity(count / 2),
        last_complete: None,
    };
    let target = DeliveryTarget::Queue("jobs".parse().unwrap());
    start.wait().await;
    start.wait().await;
    while completed.load(Ordering::Relaxed) < count {
        let before = Instant::now();
        let deliveries = store
            .receive_wait(
                ConsumerAccess::Trusted,
                ns.clone(),
                target.clone(),
                batch,
                Duration::from_millis(50),
            )
            .await
            .unwrap();
        let elapsed = before.elapsed();
        if deliveries.is_empty() {
            output.empty_polls.push(elapsed);
            continue;
        }
        output.receive.latencies.push(elapsed);
        output.receive.deliveries += deliveries.len();
        let batch_count = deliveries.len();
        for delivery in deliveries {
            assert_eq!(delivery.attempt_count().get(), 1);
            let settlement = bench::settlement(&ns, &delivery);
            let before = Instant::now();
            store
                .complete(ConsumerAccess::Trusted, settlement)
                .await
                .unwrap();
            let finished = Instant::now();
            output
                .complete
                .latencies
                .push(finished.duration_since(before));
            output.last_complete = Some(finished);
            output
                .deliveries
                .push((delivery.id(), delivery.message().id()));
        }
        assert!(completed.fetch_add(batch_count, Ordering::Relaxed) + batch_count <= count);
    }
    output.complete.deliveries = output.deliveries.len();
    output
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "manual mixed actor performance benchmark"]
async fn benchmark_actor_mixed_workload() {
    let count = 10_000;
    for batch in [1, 16] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("spool.db");
        let (store, worker, ns) = setup(&path).await;
        warmup(&store, &ns, "warmup", true).await;
        let barrier = Arc::new(Barrier::new(5));
        let completed = Arc::new(AtomicUsize::new(0));
        let message = bench::message(bench::queue("jobs"), PAYLOAD);
        let mut publishers = JoinSet::new();
        let mut consumers = JoinSet::new();
        for _ in 0..2 {
            publishers.spawn(produce(
                store.clone(),
                ns.clone(),
                message.clone(),
                count / 2,
                barrier.clone(),
            ));
            consumers.spawn(consume(
                store.clone(),
                ns.clone(),
                batch,
                count,
                completed.clone(),
                barrier.clone(),
            ));
        }

        let (started, published, consumed) = timeout(WATCHDOG, async {
            barrier.wait().await;
            let started = Instant::now();
            barrier.wait().await;
            let (published, consumed) = tokio::join!(
                async {
                    let mut output = Vec::new();
                    while let Some(result) = publishers.join_next().await {
                        output.push(result.unwrap());
                    }
                    output
                },
                async {
                    let mut output = Vec::new();
                    while let Some(result) = consumers.join_next().await {
                        output.push(result.unwrap());
                    }
                    output
                }
            );
            (started, published, consumed)
        })
        .await
        .expect("mixed actor benchmark exceeded watchdog");

        let mut publish = Measurements::default();
        let mut published_ids = HashSet::with_capacity(count);
        let mut last_publish = started;
        for (result, ids, last) in published {
            publish.merge(result);
            published_ids.extend(ids);
            last_publish = last_publish.max(last);
        }
        let mut receive = Measurements::default();
        let mut complete = Measurements::default();
        let mut empty = Vec::new();
        let mut delivery_ids = HashSet::with_capacity(count);
        let mut consumed_ids = HashSet::with_capacity(count);
        let mut last_complete = started;
        for result in consumed {
            receive.merge(result.receive);
            complete.merge(result.complete);
            empty.extend(result.empty_polls);
            for (delivery, message) in result.deliveries {
                assert!(delivery_ids.insert(delivery), "duplicate delivery");
                assert!(consumed_ids.insert(message), "duplicate message");
            }
            last_complete = last_complete.max(result.last_complete.unwrap_or(started));
        }
        assert_eq!(consumed_ids.len(), count);
        assert_eq!(consumed_ids, published_ids);
        assert_eq!(complete.deliveries, count);
        drop(store);
        timeout(WATCHDOG, worker.join()).await.unwrap().unwrap();
        let connection = Connection::open(path).unwrap();
        assert_eq!(
            bench::database_counts(&connection, "jobs"),
            [count, 0, 0, count, 0]
        );
        let elapsed = last_complete.max(last_publish).duration_since(started);
        bench::report(
            "actor-mixed-workload",
            json!({
                "producers": 2, "consumers": 2, "batchSize": batch, "payloadBytes": PAYLOAD,
                "measuredMessages": count, "warmupOperations": WARMUP
            }),
            json!({
                "elapsedMs": elapsed.as_secs_f64() * 1000.0,
                "producerElapsedMs": last_publish.duration_since(started).as_secs_f64() * 1000.0,
                "drainMs": last_complete.saturating_duration_since(last_publish).as_secs_f64() * 1000.0,
                "publish": publish.summary(last_publish.duration_since(started)),
                "receive": receive.summary(elapsed),
                "complete": complete.summary(elapsed),
                "emptyReceiveLatencyUs": bench::LatencySummary::from_samples(empty),
            }),
        );
    }
}
