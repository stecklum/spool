use serde_json::json;
use std::time::{Duration, Instant};

use crate::broker::{
    benchmark_support::{self as bench, Measurements, WARMUP},
    delivery::DeliveryTarget,
    message::{EntityName, MessageTtl, NewMessage},
    resource::EntityKey,
    security::authorization::ConsumerAccess,
};

use super::SqliteMessageStore;

const PAYLOAD: usize = 1024;
const NAMESPACE: &str = "benchmark";

fn setup() -> (tempfile::TempDir, SqliteMessageStore, EntityName) {
    let directory = tempfile::tempdir().unwrap();
    let mut store = SqliteMessageStore::open(&directory.path().join("spool.db")).unwrap();
    let ns = NAMESPACE.parse().unwrap();
    store.create_namespace(&ns).unwrap();
    for queue in ["jobs", "warmup"] {
        store
            .create_entity(&EntityKey::new(ns.clone(), bench::queue(queue)))
            .unwrap();
    }
    let mode: String = store
        .connection
        .pragma_query_one(None, "journal_mode")
        .unwrap();
    let synchronous: u32 = store
        .connection
        .pragma_query_one(None, "synchronous")
        .unwrap();
    assert_eq!((mode.as_str(), synchronous), ("wal", 2));
    (directory, store, ns)
}

fn seed(store: &mut SqliteMessageStore, ns: &EntityName, message: &NewMessage, count: usize) {
    for _ in 0..count {
        assert_eq!(
            bench::created(store.publish(ns, message.clone()).unwrap()).delivery_count(),
            1
        );
    }
}

fn receive_and_complete(
    store: &mut SqliteMessageStore,
    ns: &EntityName,
    name: &str,
    batch: usize,
    count: usize,
) -> (Vec<Duration>, Vec<Duration>, Duration) {
    let target = DeliveryTarget::Queue(name.parse().unwrap());
    let mut receive = Vec::with_capacity(count.div_ceil(batch));
    let mut complete = Vec::with_capacity(count);
    let started = Instant::now();
    while complete.len() < count {
        let limit = batch.min(count - complete.len());
        let before = Instant::now();
        let deliveries = store
            .receive_batch(&ConsumerAccess::Trusted, ns, &target, limit)
            .unwrap();
        receive.push(before.elapsed());
        assert_eq!(deliveries.len(), limit);
        for delivery in deliveries {
            assert_eq!(delivery.attempt_count().get(), 1);
            let settlement = bench::settlement(ns, &delivery);
            let before = Instant::now();
            store
                .complete(&ConsumerAccess::Trusted, &settlement)
                .unwrap();
            complete.push(before.elapsed());
        }
    }
    (receive, complete, started.elapsed())
}

fn warm_consumer(store: &mut SqliteMessageStore, ns: &EntityName, batch: usize) {
    seed(
        store,
        ns,
        &bench::message(bench::queue("warmup"), PAYLOAD),
        WARMUP,
    );
    receive_and_complete(store, ns, "warmup", batch, WARMUP);
}

#[test]
#[ignore = "manual SQLite payload benchmark"]
fn benchmark_publish_payload_sizes() {
    for (bytes, measured) in [
        (128, 5_000),
        (1_024, 5_000),
        (65_536, 5_000),
        (262_144, 1_000),
    ] {
        let (_directory, mut store, ns) = setup();
        let template = bench::message(bench::queue("jobs"), bytes);
        seed(&mut store, &ns, &template, WARMUP);
        let inputs = vec![template; measured];
        let mut samples = Vec::with_capacity(measured);
        let started = Instant::now();
        for input in inputs {
            let before = Instant::now();
            let receipt = bench::created(store.publish(&ns, input).unwrap());
            samples.push(before.elapsed());
            assert_eq!(receipt.delivery_count(), 1);
        }
        let elapsed = started.elapsed();
        assert_eq!(
            bench::database_counts(&store.connection, "jobs"),
            [WARMUP + measured, WARMUP + measured, 0, 0, 0]
        );
        let mut result = Measurements {
            latencies: samples,
            messages: measured,
            deliveries: measured,
        }
        .summary(elapsed);
        result["payloadMiBPerSecond"] =
            json!(bytes as f64 * measured as f64 / (1024.0 * 1024.0) / elapsed.as_secs_f64());
        bench::report(
            "sqlite-publish-payload-sizes",
            json!({"payloadBytes": bytes, "warmupOperations": WARMUP, "measuredOperations": measured}),
            result,
        );
    }
}

#[test]
#[ignore = "manual SQLite settlement benchmark"]
fn benchmark_receive_batch_and_settlement() {
    let count = 3_200;
    for batch in [1, 16, 100] {
        let (_directory, mut store, ns) = setup();
        warm_consumer(&mut store, &ns, batch);
        seed(
            &mut store,
            &ns,
            &bench::message(bench::queue("jobs"), PAYLOAD),
            count,
        );
        let samples = receive_and_complete(&mut store, &ns, "jobs", batch, count);
        assert_eq!(
            bench::database_counts(&store.connection, "jobs"),
            [count, 0, 0, count, 0]
        );
        report_consumer(
            "sqlite-receive-batch-and-settlement",
            batch,
            count,
            0,
            0,
            samples,
            None,
        );
    }
}

#[test]
#[ignore = "manual SQLite backlog benchmark"]
fn benchmark_receive_with_large_backlog() {
    let batch = 16;
    let measured = 1_000;
    for (available, historical, expired) in [
        (1_000, 0, 0),
        (10_000, 0, 0),
        (1_000, 10_000, 0),
        (1_000, 0, 10_000),
    ] {
        let (_directory, mut store, ns) = setup();
        let regular = bench::message(bench::queue("jobs"), PAYLOAD);
        warm_consumer(&mut store, &ns, batch);
        seed(&mut store, &ns, &regular, historical);
        receive_and_complete(&mut store, &ns, "jobs", 100, historical);
        if expired > 0 {
            seed(
                &mut store,
                &ns,
                &regular
                    .clone()
                    .with_ttl(MessageTtl::try_from(1000).unwrap()),
                expired,
            );
            // Give every TTL message identical, already elapsed timestamps before the timed Receive.
            assert_eq!(store.connection.execute(
                "UPDATE messages SET accepted_at_unix_ms = 0, expires_at_unix_ms = ttl_ms WHERE namespace = 'benchmark' AND target_name = 'jobs' AND ttl_ms IS NOT NULL",
                [],
            ).unwrap(), expired);
        }
        seed(&mut store, &ns, &regular, available);
        let samples = receive_and_complete(&mut store, &ns, "jobs", batch, measured);
        let first_recovery = (expired > 0).then(|| samples.0[0]);
        assert_eq!(
            bench::database_counts(&store.connection, "jobs"),
            [
                available + historical + expired,
                available - measured,
                0,
                historical + measured,
                expired
            ]
        );
        report_consumer(
            "sqlite-receive-with-large-backlog",
            batch,
            available,
            historical,
            expired,
            samples,
            first_recovery,
        );
    }
}

fn report_consumer(
    scenario: &str,
    batch: usize,
    available: usize,
    historical: usize,
    expired: usize,
    (mut receive, complete, elapsed): (Vec<Duration>, Vec<Duration>, Duration),
    first_recovery: Option<Duration>,
) {
    let count = complete.len();
    assert_eq!(receive.len(), count.div_ceil(batch));
    if first_recovery.is_some() {
        receive.remove(0);
    }
    bench::report(
        scenario,
        json!({
            "batchSize": batch, "payloadBytes": PAYLOAD, "warmupOperations": WARMUP,
            "available": available, "historicalCompleted": historical, "expiredTtl": expired, "measuredDeliveries": count
        }),
        json!({
            "elapsedMs": elapsed.as_secs_f64() * 1000.0,
            "completedPerSecond": bench::per_second(count, elapsed),
            "completed": count,
            "receiveTransactions": count.div_ceil(batch),
            "receiveLatencyUs": bench::LatencySummary::from_samples(receive),
            "completeLatencyUs": bench::LatencySummary::from_samples(complete),
            "firstRecoveryReceiveUs": first_recovery.map(|duration| duration.as_secs_f64() * 1_000_000.0),
        }),
    );
}

#[test]
#[ignore = "manual SQLite batch complete benchmark"]
fn benchmark_batch_complete() {
    use crate::broker::delivery::CompleteStatus;

    let count = 3_200;
    for batch in [16, 100] {
        for mode in ["single", "batch"] {
            let (_directory, mut store, ns) = setup();
            warm_consumer(&mut store, &ns, batch);
            seed(
                &mut store,
                &ns,
                &bench::message(bench::queue("jobs"), PAYLOAD),
                count,
            );
            let target = DeliveryTarget::Queue("jobs".parse().unwrap());
            let access = ConsumerAccess::Trusted;
            let mut receive = Vec::with_capacity(count / batch);
            let mut complete = Vec::with_capacity(count);
            let started = Instant::now();
            for _ in 0..count / batch {
                let before = Instant::now();
                let deliveries = store.receive_batch(&access, &ns, &target, batch).unwrap();
                receive.push(before.elapsed());
                assert_eq!(deliveries.len(), batch);
                if mode == "single" {
                    for delivery in &deliveries {
                        let settlement = bench::settlement(&ns, delivery);
                        let before = Instant::now();
                        store.complete(&access, &settlement).unwrap();
                        complete.push(before.elapsed());
                    }
                } else {
                    let settlements = deliveries
                        .iter()
                        .map(|delivery| bench::settlement(&ns, delivery))
                        .collect::<Vec<_>>();
                    let before = Instant::now();
                    let results = store.complete_batch(&access, &ns, &settlements).unwrap();
                    complete.push(before.elapsed());
                    assert_eq!(results.len(), batch);
                    assert!(
                        results
                            .iter()
                            .all(|result| result.status == CompleteStatus::Completed)
                    );
                }
            }
            let elapsed = started.elapsed();
            assert_eq!(
                bench::database_counts(&store.connection, "jobs"),
                [count, 0, 0, count, 0]
            );
            bench::report(
                "sqlite-batch-complete",
                json!({"receiveBatchSize":batch,"settlementMode":mode,"payloadBytes":PAYLOAD,
                    "measuredDeliveries":count,"warmupOperations":WARMUP}),
                json!({"elapsedMs":elapsed.as_secs_f64()*1000.0,"completed":count,
                    "completedPerSecond":bench::per_second(count, elapsed),"receiveTransactions":receive.len(),
                    "completeTransactions":complete.len(),"receiveLatencyUs":bench::LatencySummary::from_samples(receive),
                    "completeLatencyUs":bench::LatencySummary::from_samples(complete)}),
            );
        }
    }
}
