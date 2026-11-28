use std::{
    sync::{Arc, atomic::AtomicBool},
    time::Instant,
};

use rusqlite::Connection;
use tokio::{
    sync::Barrier,
    task::JoinSet,
    time::{Instant as ScheduleTime, sleep_until},
};

use crate::broker::benchmark_support::{self as bench, Measurements, OpenLoopCounts, WARMUP};

use super::*;

const PAYLOAD: usize = 1_024;
const PUBLISH: &str = "/v1/namespaces/benchmark/publish";
const KEYS: &str = "/v1/namespaces/benchmark/api-keys";

fn body(target: &str) -> Value {
    json!({
        "target": {"kind":"queue", "name":target}, "subject":"work.started",
        "contentType":"application/octet-stream","payloadBase64":STANDARD.encode([0; PAYLOAD])
    })
}

fn policy(applications: usize) -> super::super::AuthorizationPolicy {
    let entries = (0..applications).map(|index| format!(
        "[[applications]]\nnamespace = \"benchmark\"\napplication = \"producer-{index}\"\npublish = [\"queue:jobs\", \"queue:warmup\"]\n"
    )).collect::<String>();
    authorization_policy(&entries)
}

async fn provision(broker: &HttpBroker) {
    broker.namespace("benchmark").await;
    for queue in ["jobs", "warmup"] {
        broker.queue("benchmark", queue).await;
    }
}

async fn key(broker: &HttpBroker, index: usize) -> String {
    let response = broker
        .post(KEYS, json!({"application":format!("producer-{index}")}))
        .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let value: Value = response.json().await.unwrap();
    value["apiKey"].as_str().unwrap().into()
}

enum PublishResult {
    Created,
    Rejected(String),
    Failed,
}

async fn publish(
    client: &Client,
    endpoint: Url,
    credential: &str,
    publication: &Value,
) -> PublishResult {
    let Ok(response) = client
        .post(endpoint)
        .bearer_auth(credential)
        .json(publication)
        .send()
        .await
    else {
        return PublishResult::Failed;
    };
    let status = response.status();
    let Ok(result) = response.json::<Value>().await else {
        return PublishResult::Failed;
    };
    match status {
        StatusCode::CREATED
            if result["outcome"] == "created"
                && result["deliveryCount"] == 1
                && result["messageId"].as_str().is_some() =>
        {
            PublishResult::Created
        }
        StatusCode::TOO_MANY_REQUESTS => match result["code"].as_str() {
            Some(
                code @ ("rate_limited"
                | "authentication_capacity_exhausted"
                | "request_capacity_exhausted"
                | "consumer_capacity_exhausted"),
            ) => PublishResult::Rejected(code.into()),
            _ => PublishResult::Failed,
        },
        _ => PublishResult::Failed,
    }
}

async fn closed_loop(
    broker: &HttpBroker,
    auth: &str,
    producers: usize,
    operations: usize,
    target: &str,
) -> (Value, usize, usize) {
    let mut tasks = JoinSet::new();
    let barrier = Arc::new(Barrier::new(producers + 1));
    for index in 0..producers {
        let barrier = barrier.clone();
        let client = broker.client.clone();
        let endpoint = broker.url(PUBLISH);
        let credential = auth.to_owned();
        let publication = body(target);
        let count = operations / producers + usize::from(index < operations % producers);
        tasks.spawn(async move {
            let mut samples = Measurements::default();
            let mut rejected = 0;
            let mut failed = 0;
            barrier.wait().await;
            barrier.wait().await;
            for _ in 0..count {
                let before = Instant::now();
                match publish(&client, endpoint.clone(), &credential, &publication).await {
                    PublishResult::Created => {
                        samples.latencies.push(before.elapsed());
                        samples.messages += 1;
                        samples.deliveries += 1;
                    }
                    PublishResult::Rejected(_) => rejected += 1,
                    PublishResult::Failed => failed += 1,
                }
            }
            (samples, rejected, failed, Instant::now())
        });
    }
    barrier.wait().await;
    let started = Instant::now();
    barrier.wait().await;
    let mut last = started;
    let mut merged = Measurements::default();
    let mut rejected = 0;
    let mut failed = 0;
    timeout(Duration::from_secs(120), async {
        while let Some(result) = tasks.join_next().await {
            let (samples, rate_limited, errors, finished) = result.unwrap();
            merged.merge(samples);
            rejected += rate_limited;
            failed += errors;
            last = last.max(finished);
        }
    })
    .await
    .expect("HTTP benchmark exceeded watchdog");
    (
        merged.summary(last.duration_since(started)),
        rejected,
        failed,
    )
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "manual HTTP authentication benchmark"]
async fn benchmark_http_publish_authentication() {
    use crate::broker::security::oauth2::{OAuth2Config, OAuth2Verifier, tests::CONFIG};
    for producers in [1, 8] {
        for authentication in ["bootstrap", "api-key", "oauth2"] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("broker.db");
            let server = if authentication == "oauth2" {
                Some(oauth2::jwks_server(Arc::new(AtomicBool::new(false))).await)
            } else {
                None
            };
            let verifier = match &server {
                Some(server) => {
                    let bindings = CONFIG
                        .replace("namespace = \"demo\"", "namespace = \"benchmark\"")
                        .replace(
                            "application = \"export-worker\"",
                            "application = \"producer-0\"",
                        );
                    Some(Arc::new(
                        OAuth2Verifier::load(OAuth2Config::for_loopback_test(
                            &bindings,
                            server.endpoint.clone(),
                        ))
                        .await
                        .unwrap(),
                    ))
                }
                None => None,
            };
            let broker = HttpBroker::start_with_policy(&path, verifier, policy(1), |state| {
                state.limits = Arc::new(super::super::RateLimits::with_limits(
                    &state.authorization,
                    (100_000, 100_000),
                    (100_000, 100_000),
                    Instant::now,
                ));
            })
            .await;
            provision(&broker).await;
            let credential = match authentication {
                "api-key" => key(&broker, 0).await,
                "oauth2" => oauth2::token("service-account", "benchmark"),
                _ => TEST_TOKEN.to_owned(),
            };
            let (warmup, rejected, failed) =
                closed_loop(&broker, &credential, producers, WARMUP, "warmup").await;
            assert_eq!(
                (warmup["messages"].as_u64(), rejected, failed),
                (Some(WARMUP as u64), 0, 0)
            );
            let (mut result, rejected, failed) =
                closed_loop(&broker, &credential, producers, 5000, "jobs").await;
            result["rateLimited"] = json!(rejected);
            result["failed"] = json!(failed);
            bench::report(
                "http-publish-authentication",
                json!({
                    "profile":"capacity","authentication":authentication,"producers":producers,
                    "payloadBytes":PAYLOAD,"warmupOperations":WARMUP,"measuredOperations":5000
                }),
                result.clone(),
            );
            broker.stop().await;
            if let Some(server) = server {
                server.shutdown().await;
            }
            assert_eq!(
                (rejected, failed),
                (0, 0),
                "unexpected Capacity-profile failures"
            );
            let db = Connection::open(path).unwrap();
            assert_eq!(bench::database_counts(&db, "jobs"), [5000, 5000, 0, 0, 0]);
        }
    }
}

const MAX_IN_FLIGHT: usize = 128;

type RequestResult = (PublishResult, Duration, ScheduleTime);

fn collect(
    result: RequestResult,
    counts: &mut OpenLoopCounts,
    accepted: &mut Vec<Duration>,
    rejected: &mut Vec<Duration>,
    last_finish: &mut ScheduleTime,
) {
    let (result, elapsed, finished) = result;
    *last_finish = (*last_finish).max(finished);
    match result {
        PublishResult::Created => {
            counts.created += 1;
            accepted.push(elapsed);
        }
        PublishResult::Rejected(code) => {
            *counts.rate_limited.entry(code).or_default() += 1;
            rejected.push(elapsed);
        }
        PublishResult::Failed => counts.failed += 1,
    }
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "manual HTTP open-loop saturation benchmark"]
async fn benchmark_http_rate_limit_saturation() {
    let duration = Duration::from_secs(30);
    for (applications, rates) in [
        (1, &[10, 20, 40, 100][..]),
        (6, &[10, 20, 40, 100, 120][..]),
    ] {
        for &rate in rates {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("broker.db");
            let broker =
                HttpBroker::start_with_policy(&path, None, policy(applications), |_| {}).await;
            provision(&broker).await;
            let mut credentials = Vec::new();
            for index in 0..applications {
                let secret = Arc::<str>::from(key(&broker, index).await);
                assert!(matches!(
                    publish(
                        &broker.client,
                        broker.url(PUBLISH),
                        &secret,
                        &body("warmup")
                    )
                    .await,
                    PublishResult::Created
                ));
                credentials.push(secret);
            }
            // Refill both standard token buckets before the independent measurement.
            tokio::time::sleep(Duration::from_secs(2)).await;

            let planned = (rate * duration.as_secs()) as usize;
            let mut counts = OpenLoopCounts {
                scheduled: planned,
                ..Default::default()
            };
            let mut accepted = Vec::with_capacity(planned);
            let mut rejected = Vec::with_capacity(planned);
            let mut tasks = JoinSet::new();
            let publication = Arc::new(body("jobs"));
            let started = ScheduleTime::now();
            let end = started + duration;
            let mut last_finish = started;
            let offset = |index: usize| Duration::from_nanos(index as u64 * 1_000_000_000 / rate);
            for index in 0..planned {
                let scheduled = started + offset(index);
                sleep_until(scheduled).await;
                while let Some(result) = tasks.try_join_next() {
                    collect(
                        result.unwrap(),
                        &mut counts,
                        &mut accepted,
                        &mut rejected,
                        &mut last_finish,
                    );
                }
                if ScheduleTime::now() >= started + offset(index + 1) {
                    counts.dropped_late += 1;
                    continue;
                }
                if tasks.len() >= MAX_IN_FLIGHT {
                    counts.dropped_capacity += 1;
                    continue;
                }
                counts.submitted += 1;
                let client = broker.client.clone();
                let endpoint = broker.url(PUBLISH);
                let credential = credentials[index % applications].clone();
                let publication = publication.clone();
                tasks.spawn(async move {
                    let result = publish(&client, endpoint, &credential, &publication).await;
                    let finished = ScheduleTime::now();
                    (result, finished.duration_since(scheduled), finished)
                });
            }
            sleep_until(end).await;
            while let Some(result) = tasks.join_next().await {
                collect(
                    result.unwrap(),
                    &mut counts,
                    &mut accepted,
                    &mut rejected,
                    &mut last_finish,
                );
            }
            counts.verify();
            broker.stop().await;
            let connection = Connection::open(path).unwrap();
            let persisted = bench::database_counts(&connection, "jobs");
            assert_eq!(persisted, [persisted[0], persisted[0], 0, 0, 0]);
            // If a failure happened after commit, report those rows as ambiguous.
            assert!((counts.created..=counts.created + counts.failed).contains(&persisted[0]));
            bench::report(
                "http-rate-limit-saturation",
                json!({
                    "profile":"standard","offeredPerSecond":rate,"applications":applications,"durationSeconds":duration.as_secs(),
                    "maxInFlight":MAX_IN_FLIGHT,"payloadBytes":PAYLOAD,"warmupOperations":applications
                }),
                json!({
                    "elapsedMs":duration.as_millis(),
                    "drainMs":last_finish.saturating_duration_since(end).as_secs_f64() * 1000.0,
                    "counts": counts,
                    "createdPerSecond": bench::per_second(counts.created,duration),
                    "persistedMessages":persisted[0],
                    "createdLatencyUs":bench::LatencySummary::from_samples(accepted),
                    "rejectedLatencyUs":bench::LatencySummary::from_samples(rejected),
                }),
            );
        }
    }
}
