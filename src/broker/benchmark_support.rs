use std::{collections::BTreeMap, time::Duration};

use bytes::Bytes;
use rusqlite::{Connection, params};
use serde::Serialize;
use serde_json::{Value, json};

use super::{
    delivery::LeaseSettlement,
    message::{EntityName, MessageHeaders, MessageMetadata, NewMessage, PublishTarget},
    publish::{PublishOutcome, PublishReceipt},
};

pub(super) const WARMUP: usize = 100;

#[derive(Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct LatencySummary {
    samples: usize,
    min: f64,
    mean: f64,
    p50: f64,
    p95: f64,
    p99: f64,
    max: f64,
}

impl LatencySummary {
    pub(super) fn from_samples(mut samples: Vec<Duration>) -> Option<Self> {
        samples.sort_unstable();
        let at = |rank: usize| micros(samples[(samples.len() * rank).div_ceil(100) - 1]);
        Some(Self {
            samples: samples.len(),
            min: micros(*samples.first()?),
            mean: samples.iter().copied().map(micros).sum::<f64>() / samples.len() as f64,
            p50: at(50),
            p95: at(95),
            p99: at(99),
            max: micros(*samples.last()?),
        })
    }
}

fn micros(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1_000_000.0
}

#[derive(Default)]
pub(super) struct Measurements {
    pub(super) latencies: Vec<Duration>,
    pub(super) messages: usize,
    pub(super) deliveries: usize,
}

impl Measurements {
    pub(super) fn merge(&mut self, other: Self) {
        self.latencies.extend(other.latencies);
        self.messages += other.messages;
        self.deliveries += other.deliveries;
    }

    pub(super) fn summary(self, elapsed: Duration) -> Value {
        json!({
            "elapsedMs": micros(elapsed) / 1000.0,
            "operations": self.latencies.len(),
            "operationsPerSecond": per_second(self.latencies.len(), elapsed),
            "messages": self.messages,
            "messagesPerSecond": per_second(self.messages, elapsed),
            "deliveries": self.deliveries,
            "deliveriesPerSecond": per_second(self.deliveries, elapsed),
            "latencyUs": LatencySummary::from_samples(self.latencies),
        })
    }
}

pub(super) fn per_second(count: usize, elapsed: Duration) -> Option<f64> {
    (!elapsed.is_zero()).then(|| count as f64 / elapsed.as_secs_f64())
}

#[derive(Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct OpenLoopCounts {
    pub(super) scheduled: usize,
    pub(super) submitted: usize,
    pub(super) created: usize,
    pub(super) rate_limited: BTreeMap<String, usize>,
    pub(super) failed: usize,
    pub(super) dropped_late: usize,
    pub(super) dropped_capacity: usize,
}

impl OpenLoopCounts {
    pub(super) fn verify(&self) {
        assert_eq!(
            self.scheduled,
            self.submitted + self.dropped_late + self.dropped_capacity
        );
        assert_eq!(
            self.submitted,
            self.created + self.failed + self.rate_limited.values().sum::<usize>()
        );
    }
}

pub(super) fn report(scenario: &str, configuration: Value, result: Value) {
    println!(
        "SPOOL_BENCH {}",
        json!({
            "chapter": 56,
            "scenario": scenario,
            "sqliteVersion": rusqlite::version(),
            "configuration": configuration,
            "result": result
        })
    );
}

pub(super) fn message(target: PublishTarget, bytes: usize) -> NewMessage {
    NewMessage::try_new(
        target,
        "work.started".parse().unwrap(),
        "application/octet-stream".parse().unwrap(),
        Bytes::from(vec![0; bytes]),
        MessageMetadata::try_new(
            MessageHeaders::try_from_entries(vec![]).unwrap(),
            None,
            None,
        )
        .unwrap(),
    )
    .unwrap()
}

pub(super) fn created(outcome: PublishOutcome) -> PublishReceipt {
    match outcome {
        PublishOutcome::Created(receipt) => receipt,
        PublishOutcome::Existing(_) => panic!("workload must create a new message"),
    }
}

pub(super) fn queue(name: &str) -> PublishTarget {
    PublishTarget::Queue(name.parse().unwrap())
}

pub(super) fn database_counts(connection: &Connection, target: &str) -> [usize; 5] {
    connection
        .query_row(
            "SELECT
            (SELECT count(*) FROM messages WHERE namespace = 'benchmark' AND target_name = ?1),
            count(*) FILTER (WHERE state = 'available'),
            count(*) FILTER (WHERE state = 'leased'),
            count(*) FILTER (WHERE state = 'completed'),
            count(*) FILTER (WHERE state = 'dead_lettered')
         FROM deliveries WHERE namespace = 'benchmark' AND target_name = ?1",
            params![target],
            |row| {
                Ok([
                    row.get::<_, i64>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, i64>(4)?,
                ])
            },
        )
        .unwrap()
        .map(|count| usize::try_from(count).unwrap())
}

pub(super) fn settlement(
    namespace: &EntityName,
    delivery: &super::delivery::LeasedDelivery,
) -> LeaseSettlement {
    LeaseSettlement::new(namespace.clone(), delivery.id(), delivery.lease().token())
}

#[test]
fn benchmark_statistics_calculate_expected_percentiles() {
    assert_eq!(LatencySummary::from_samples(vec![]), None);
    let us = Duration::from_micros;
    let single = LatencySummary::from_samples(vec![us(7)]).unwrap();
    assert_eq!(
        [
            single.min,
            single.mean,
            single.p50,
            single.p95,
            single.p99,
            single.max
        ],
        [7.0; 6]
    );
    let samples = (1..=100).rev().map(us).collect();
    let summary = LatencySummary::from_samples(samples).unwrap();
    assert_eq!(summary.samples, 100);
    assert_eq!(
        [
            summary.min,
            summary.mean,
            summary.p50,
            summary.p95,
            summary.p99,
            summary.max
        ],
        [1.0, 50.5, 50.0, 95.0, 99.0, 100.0]
    );
    let small = LatencySummary::from_samples(vec![us(3), us(1), us(2)]).unwrap();
    assert_eq!([small.p50, small.p95, small.p99], [2.0, 3.0, 3.0]);
}

#[test]
fn benchmark_aggregation_preserves_counts_and_samples() {
    let mut merged = Measurements {
        latencies: vec![Duration::from_micros(1)],
        messages: 1,
        deliveries: 3,
    };
    merged.merge(Measurements {
        latencies: vec![Duration::from_micros(2), Duration::from_micros(3)],
        messages: 2,
        deliveries: 6,
    });
    let output = merged.summary(Duration::from_secs(2));
    assert_eq!(output["operations"], 3);
    assert_eq!(output["messages"], 3);
    assert_eq!(output["deliveries"], 9);
    assert_eq!(output["operationsPerSecond"], 1.5);
    assert_eq!(output["deliveriesPerSecond"], 4.5);
    assert_eq!(output["latencyUs"]["samples"], 3);
    assert_eq!(output["latencyUs"]["p99"], 3.0);
}

#[test]
fn benchmark_accounting_distinguishes_failures_and_dropped_iterations() {
    let counts = OpenLoopCounts {
        scheduled: 13,
        submitted: 9,
        created: 4,
        failed: 2,
        rate_limited: BTreeMap::from([
            ("rate_limited".into(), 2),
            ("request_capacity_exhausted".into(), 1),
        ]),
        dropped_late: 1,
        dropped_capacity: 3,
    };
    counts.verify();
    let output = serde_json::to_value(counts).unwrap();
    assert_eq!(output["scheduled"], 13);
    assert_eq!(output["submitted"], 9);
    assert_eq!(output["created"], 4);
    assert_eq!(output["rateLimited"]["rate_limited"], 2);
    assert_eq!(output["failed"], 2);
    assert_eq!(output["droppedLate"], 1);
    assert_eq!(output["droppedCapacity"], 3);
}
