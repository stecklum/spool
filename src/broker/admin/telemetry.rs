use std::{
    collections::{BTreeMap, VecDeque},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, OnceLock, RwLock,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use opentelemetry::{KeyValue, logs::AnyValue};
use opentelemetry_sdk::{
    error::OTelSdkResult,
    logs::{LogBatch, LogExporter},
    metrics::{
        Temporality,
        data::{AggregatedMetrics, HistogramDataPoint, MetricData, ResourceMetrics},
        exporter::PushMetricExporter,
    },
    trace::{SpanData, SpanExporter},
};
use rusqlite::{Connection, OpenFlags, params};
use serde::Serialize;
use serde_json::{Value, json};
use tokio::sync::{Semaphore, watch};
use tokio_util::sync::CancellationToken;

use super::{
    AdminError, DiagnosticQuery,
    configuration::Active,
    inspect::{self, Reader, Scope},
    now_ms,
};

const HISTORY_MS: i64 = 86_400_000;
pub(crate) const INTERVAL: Duration = Duration::from_secs(5);
const MAX_SAMPLE_GAP_MS: i64 = 7_500;
const OVERVIEW_COUNTERS: [&str; 5] = [
    "messages.created",
    "deliveries.completed",
    "deliveries.retries_scheduled",
    "deliveries.dead_lettered",
    "deliveries.lease_lost",
];
const MAX_PENDING: usize = 2048;
const TRACE_RATE: f64 = 0.1;

static SIGNALS: OnceLock<Signals> = OnceLock::new();
fn signals() -> &'static Signals {
    SIGNALS.get_or_init(Signals::default)
}

#[derive(Default)]
struct Signals {
    metrics: RwLock<Option<Sample>>,
    diagnostics: Mutex<VecDeque<Diagnostic>>,
    dropped: AtomicU64,
}

fn enqueue(event: Diagnostic) {
    if let Ok(mut queue) = signals().diagnostics.try_lock() {
        if queue.len() == MAX_PENDING {
            queue.pop_front();
            signals().dropped.fetch_add(1, Ordering::Relaxed);
        }
        queue.push_back(event);
    } else {
        signals().dropped.fetch_add(1, Ordering::Relaxed);
    }
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Sample {
    time_ms: i64,
    values: BTreeMap<String, f64>,
}

struct Diagnostic {
    time_ms: i64,
    kind: &'static str,
    trace_id: Option<String>,
    level: Option<&'static str>,
    data: Value,
}

#[derive(Debug)]
pub(crate) struct MetricTap;

fn string_attribute<'a>(
    mut attributes: impl Iterator<Item = &'a KeyValue>,
    key: &str,
) -> Option<&'a str> {
    attributes.find_map(|attribute| match &attribute.value {
        opentelemetry::Value::String(value) if attribute.key.as_str() == key => {
            Some(value.as_str())
        }
        _ => None,
    })
}

fn http_group<'a>(attributes: impl Iterator<Item = &'a KeyValue>) -> &'static str {
    match string_attribute(attributes, "http.route") {
        Some("/livez" | "/readyz") => "http.probe",
        Some(super::super::api::RECEIVE_HTTP_ROUTE) => "http.receive",
        Some(route) if route.starts_with("/v1/") => "http.operation",
        _ => "http.other",
    }
}

#[derive(Default)]
struct HistogramSummary {
    buckets: Vec<u64>,
    bounds: Vec<f64>,
    maximum: Option<f64>,
}

impl HistogramSummary {
    fn add(&mut self, point: &HistogramDataPoint<f64>) {
        if self.bounds.is_empty() {
            self.bounds = point.bounds().collect();
        }
        self.buckets.resize(self.bounds.len() + 1, 0);
        for (bucket, count) in self.buckets.iter_mut().zip(point.bucket_counts()) {
            *bucket += count;
        }
        if let Some(value) = point.max() {
            self.maximum = Some(self.maximum.map_or(value, |maximum| maximum.max(value)));
        }
    }

    fn percentiles(&self, name: &str, values: &mut BTreeMap<String, f64>) {
        let total = self.buckets.iter().sum::<u64>();
        if total == 0 {
            return;
        }
        for percent in [50, 95, 99] {
            let rank = total.saturating_mul(percent).div_ceil(100);
            let mut count = 0;
            if let Some(index) = self.buckets.iter().position(|bucket| {
                count += bucket;
                count >= rank
            }) {
                let upper = self.bounds.get(index).copied();
                let estimate = match (upper, self.maximum) {
                    (Some(upper), Some(maximum)) => Some(upper.min(maximum)),
                    _ => upper.or(self.maximum),
                };
                if let Some(seconds) = estimate {
                    values.insert(format!("{name}.p{percent}Ms"), seconds * 1000.0);
                }
            }
        }
    }
}

impl PushMetricExporter for MetricTap {
    async fn export(&self, metrics: &ResourceMetrics) -> OTelSdkResult {
        let mut values = BTreeMap::new();
        for metric in metrics.scope_metrics().flat_map(|scope| scope.metrics()) {
            let Some(name) = metric.name().strip_prefix("spool.broker.") else {
                continue;
            };
            match metric.data() {
                AggregatedMetrics::U64(MetricData::Sum(sum)) => {
                    let seconds = sum
                        .time()
                        .duration_since(sum.start_time())
                        .unwrap_or_default()
                        .as_secs_f64();
                    for point in sum.data_points() {
                        if OVERVIEW_COUNTERS.contains(&name) {
                            *values.entry(format!("{name}/count")).or_default() +=
                                point.value() as f64;
                        }
                        if seconds <= 0.0 {
                            continue;
                        }
                        let key = match name {
                            "http.requests" => {
                                format!("{}.requests/s", http_group(point.attributes()))
                            }
                            "http.requests.rejected" => {
                                format!("{}.rejected/s", http_group(point.attributes()))
                            }
                            "http.client_rejections" | "http.server_errors" => {
                                if http_group(point.attributes()) == "http.probe" {
                                    continue;
                                }
                                format!("{name}/s")
                            }
                            "http.receive.outcomes" | "amqp.publish.outcomes" => {
                                let Some(outcome) = string_attribute(point.attributes(), "outcome")
                                else {
                                    continue;
                                };
                                format!("{name}.{outcome}/s")
                            }
                            "amqp.handshakes" => {
                                if let Some(outcome @ ("failed" | "rejected")) =
                                    string_attribute(point.attributes(), "outcome")
                                {
                                    *values
                                        .entry(format!("amqp.handshakes.{outcome}/s"))
                                        .or_default() += point.value() as f64 / seconds;
                                }
                                format!("{name}/s")
                            }
                            _ => format!("{name}/s"),
                        };
                        *values.entry(key).or_default() += point.value() as f64 / seconds;
                    }
                }
                AggregatedMetrics::U64(MetricData::Gauge(gauge))
                    if matches!(
                        name,
                        "ready" | "storage.channel.used" | "amqp.connections.current"
                    ) =>
                {
                    if let Some(point) = gauge.data_points().next() {
                        values.insert(name.to_owned(), point.value() as f64);
                    }
                }
                AggregatedMetrics::F64(MetricData::Histogram(histogram)) => {
                    let mut summaries = BTreeMap::<_, HistogramSummary>::new();
                    for point in histogram.data_points() {
                        let name = match name {
                            "http.request.duration" => match http_group(point.attributes()) {
                                "http.operation" => "http.operation.duration",
                                "http.receive" => "http.receive.duration",
                                "http.probe" => "http.probe.duration",
                                _ => "http.other.duration",
                            },
                            _ => name,
                        };
                        summaries.entry(name).or_default().add(point);
                    }
                    for (name, summary) in summaries {
                        summary.percentiles(name, &mut values);
                    }
                }
                _ => {}
            }
        }
        for rate in [
            "messages.created/s",
            "messages.deduplicated/s",
            "deliveries.created/s",
            "deliveries.received/s",
            "deliveries.completed/s",
            "deliveries.renewed/s",
            "deliveries.abandoned/s",
            "deliveries.retries_scheduled/s",
            "deliveries.dead_lettered/s",
            "deliveries.lease_lost/s",
            "http.operation.requests/s",
            "http.receive.requests/s",
            "http.probe.requests/s",
            "http.other.requests/s",
            "http.operation.rejected/s",
            "http.receive.rejected/s",
            "webhook.attempts/s",
            "webhook.failures/s",
            "storage.command.failures/s",
            "http.client_rejections/s",
            "http.server_errors/s",
            "http.receive.outcomes.empty/s",
            "http.receive.outcomes.delivered/s",
            "http.receive.outcomes.failed/s",
        ] {
            values.entry(rate.to_owned()).or_insert(0.0);
        }
        if values.contains_key("amqp.connections.current") {
            for rate in [
                "amqp.handshakes.failed/s",
                "amqp.handshakes.rejected/s",
                "amqp.connections.refused/s",
                "amqp.publish.outcomes.accepted/s",
                "amqp.publish.outcomes.rejected/s",
                "amqp.publish.outcomes.unknown/s",
            ] {
                values.entry(rate.to_owned()).or_insert(0.0);
            }
        }
        for name in OVERVIEW_COUNTERS {
            values.entry(format!("{name}/count")).or_insert(0.0);
        }
        if let Ok(mut last) = signals().metrics.write() {
            *last = Some(Sample {
                time_ms: now_ms(),
                values,
            });
        }
        Ok(())
    }

    fn force_flush(&self) -> OTelSdkResult {
        Ok(())
    }
    fn shutdown_with_timeout(&self, _: Duration) -> OTelSdkResult {
        Ok(())
    }
    fn temporality(&self) -> Temporality {
        Temporality::Delta
    }
}

#[derive(Debug)]
pub(crate) struct TraceTap;

impl SpanExporter for TraceTap {
    async fn export(&self, batch: Vec<SpanData>) -> OTelSdkResult {
        for span in batch {
            if !span.name.starts_with("spool.") {
                continue;
            }
            let trace = span.span_context.trace_id();
            let hash = u64::from_be_bytes(trace.to_bytes()[8..].try_into().expect("trace suffix"));
            if (hash as f64 / u64::MAX as f64) >= TRACE_RATE {
                continue;
            }
            let attributes = span
                .attributes
                .iter()
                .filter(|item| {
                    matches!(
                        item.key.as_str(),
                        "operation"
                            | "http.route"
                            | "http.response.status_code"
                            | "auth_method"
                            | "http_status"
                            | "settlement"
                            | "deliveries"
                            | "request.duration_ms"
                    )
                })
                .map(|item| {
                    (
                        item.key.as_str(),
                        item.value.to_string().chars().take(200).collect::<String>(),
                    )
                })
                .collect::<BTreeMap<_, _>>();
            let component = match span.name.as_ref() {
                name if name.starts_with("spool.broker.storage.") => "storage",
                name if name.starts_with("spool.broker.webhook.") => "webhook",
                name if name.starts_with("spool.broker.amqp.") => "amqp",
                "spool.broker.http_request" | "spool.broker.receive.result" => "http",
                _ => "broker",
            };
            enqueue(Diagnostic {
                time_ms: millis(span.start_time),
                kind: "trace",
                trace_id: Some(trace.to_string()),
                level: None,
                data: json!({"name":span.name,"spanId":span.span_context.span_id().to_string(),
                    "parentSpanId":span.parent_span_id.to_string(),
                    "durationMs":span.end_time.duration_since(span.start_time).unwrap_or_default().as_secs_f64()*1000.0,
                    "attributes":attributes,"component":component}),
            });
        }
        Ok(())
    }
}

#[derive(Debug)]
pub(crate) struct LogTap;

impl LogExporter for LogTap {
    async fn export(&self, batch: LogBatch<'_>) -> OTelSdkResult {
        for (record, _) in batch.iter() {
            let Some(target) = record.target().filter(|target| target.starts_with("spool")) else {
                continue;
            };
            let Some(level @ ("INFO" | "WARN" | "ERROR")) = record.severity_text() else {
                continue;
            };
            let message = match record.body() {
                Some(AnyValue::String(message))
                    if matches!(
                        message.as_str(),
                        "API key issued"
                            | "API key revoked"
                            | "broker listening"
                            | "broker component failed"
                            | "Broker storage operation failed"
                            | "broker retention batch committed"
                            | "broker retention batch failed"
                            | "broker retention recovered"
                            | "broker retention scheduler failed"
                            | "broker retention scheduler recovered"
                            | "Administrative read failed"
                            | "statistics sampling failed"
                            | "Broker is waiting for its first access policy"
                            | "Broker is ready"
                            | "Broker lost readiness"
                            | "Broker shutdown started"
                            | "Broker access policy applied"
                            | "Broker configuration applied"
                            | "Broker statistics sampling started"
                            | "Broker statistics sampling recovered"
                            | "Broker statistics sampling failed"
                            | "Slow broker HTTP request"
                            | "Broker operational failure"
                            | "Broker operational failures repeated"
                    ) =>
                {
                    message.as_str().to_owned()
                }
                _ => "Broker diagnostic event".into(),
            };
            let fields = record
                .attributes_iter()
                .filter_map(|(key, value)| {
                    let value = match (key.as_str(), value) {
                        (
                            "category" | "component" | "operation" | "reason" | "http.route",
                            AnyValue::String(value),
                        ) => Some(value.as_str().chars().take(100).collect::<String>()),
                        (
                            "http.response.status_code"
                            | "failed_samples"
                            | "revision"
                            | "occurrences",
                            AnyValue::Int(value),
                        ) => Some(value.to_string()),
                        ("duration_ms", AnyValue::Double(value)) => Some(format!("{value:.2}")),
                        _ => None,
                    }?;
                    Some((key.as_str(), value))
                })
                .collect::<BTreeMap<_, _>>();
            // A sidecar failure is reflected in capture status and external logs.
            // Re-enqueuing the warning would load the same writer that failed.
            let component = match fields.get("component").map(String::as_str) {
                Some("telemetry") => continue,
                Some(known @ ("storage" | "amqp" | "webhook" | "http")) => known,
                _ if message == "Slow broker HTTP request" => "http",
                _ if message == "Broker storage operation failed" => "storage",
                _ => "broker",
            };
            enqueue(Diagnostic {
                time_ms: record.timestamp().map(millis).unwrap_or_else(now_ms),
                kind: "log",
                trace_id: record
                    .trace_context()
                    .map(|context| context.trace_id.to_string()),
                level: Some(level),
                data: json!({"target":target.as_ref(),"message":message,"fields":fields,"component":component}),
            });
        }
        Ok(())
    }
}

fn millis(time: SystemTime) -> i64 {
    time.duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

#[derive(Default)]
struct Capture {
    last_persisted_at_ms: Option<i64>,
    failed: bool,
}

impl Capture {
    fn status(&self, now: i64) -> &'static str {
        match (self.failed, self.last_persisted_at_ms) {
            (true, _) => "unavailable",
            (false, None) => "initializing",
            (false, Some(last)) if now.saturating_sub(last) > 15_000 => "stale",
            _ => "fresh",
        }
    }
}

#[derive(Clone)]
struct TargetSample {
    time_ms: i64,
    counts: Value,
    delivery_state: Option<crate::broker::store::delivery_pause::DeliveryState>,
}

#[derive(Clone)]
pub(super) struct Telemetry {
    path: PathBuf,
    reader: Reader,
    history_slots: Arc<Semaphore>,
    capture: Arc<RwLock<Capture>>,
    live: Arc<Mutex<BTreeMap<String, TargetSample>>>,
}

impl Telemetry {
    pub(super) fn new(db: &Path, reader: Reader) -> Self {
        let mut path = db.as_os_str().to_owned();
        path.push(".telemetry.sqlite");
        Self {
            path: path.into(),
            reader,
            history_slots: Arc::new(Semaphore::new(2)),
            capture: Arc::new(RwLock::new(Capture::default())),
            live: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }

    pub(super) async fn live(&self, scope: Scope) -> Result<Value, AdminError> {
        let key = scope.key();
        let global = signals()
            .metrics
            .read()
            .ok()
            .and_then(|sample| sample.clone())
            .filter(|sample| now_ms().saturating_sub(sample.time_ms) <= 15_000);
        let time = now_ms();
        let mut target = None;
        let mut sampled = None;
        let mut target_status = None;
        let mut delivery_state = None;
        if key != "broker" {
            let cached = self
                .live
                .lock()
                .map_err(|_| AdminError::Unavailable)?
                .get(&key)
                .filter(|sample| time - sample.time_ms < 4_000)
                .cloned();
            let point = match cached {
                Some(cached) => Ok(Some(cached)),
                None => {
                    self.reader
                        .read(move |db| {
                            let tx = db.transaction()?;
                            if !scope.exists(&tx)? {
                                return Ok(None);
                            }
                            Ok(Some(TargetSample {
                                time_ms: now_ms(),
                                delivery_state: scope.delivery_state(&tx)?,
                                counts: inspect::counts(&tx, &scope)?,
                            }))
                        })
                        .await
                }
            };
            target_status = Some(match &point {
                Ok(Some(_)) => "fresh",
                Ok(None) => "missing",
                Err(_) => "unavailable",
            });
            if let Ok(Some(point)) = point {
                let mut live = self.live.lock().map_err(|_| AdminError::Unavailable)?;
                if live.len() >= 64 {
                    live.retain(|_, sample| time - sample.time_ms < 10_000);
                }
                if live.len() < 64 {
                    live.insert(key.clone(), point.clone());
                }
                sampled = Some(point.time_ms);
                target = Some(point.counts);
                delivery_state = point.delivery_state;
            }
        }
        Ok(
            json!({"scope":key,"timeMs":time,"global":global,"target":target,"targetAtMs":sampled,"targetStatus":target_status,"deliveryState":delivery_state}),
        )
    }

    pub(super) fn invalidate_targets(&self) {
        if let Ok(mut live) = self.live.lock() {
            live.clear();
        }
    }

    pub(super) async fn run(
        self,
        active: watch::Receiver<Arc<Active>>,
        shutdown: CancellationToken,
    ) {
        let mut ticks = tokio::time::interval(INTERVAL);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut cycle = 0_u64;
        loop {
            tokio::select! {
                _=shutdown.cancelled()=>break,
                _=ticks.tick()=>{},
            }
            cycle += 1;
            let global = signals()
                .metrics
                .read()
                .ok()
                .and_then(|sample| sample.clone());
            let mut rows = Vec::new();
            if let Some(sample) = global.filter(|sample| now_ms() - sample.time_ms <= 15_000) {
                rows.push(("broker".to_owned(), sample.time_ms, json!(sample.values)));
            }
            if cycle.is_multiple_of(3) {
                let scopes = active.borrow().history.clone();
                if let Ok(mut targets) = self
                    .reader
                    .read(move |db| {
                        let tx = db.transaction()?;
                        let time = now_ms();
                        let points = scopes
                            .iter()
                            .filter_map(|scope| match scope.exists(&tx) {
                                Ok(true) => Some(
                                    inspect::counts(&tx, scope)
                                        .map(|counts| (scope.key(), time, counts)),
                                ),
                                Ok(false) => None,
                                Err(error) => Some(Err(error)),
                            })
                            .collect::<rusqlite::Result<Vec<_>>>()?;
                        tx.commit()?;
                        Ok(points)
                    })
                    .await
                {
                    rows.append(&mut targets);
                }
            }
            let events = signals()
                .diagnostics
                .lock()
                .map(|mut queue| queue.drain(..).collect::<Vec<_>>())
                .unwrap_or_default();
            let pending = events.len() as u64;
            let path = self.path.clone();
            let result = tokio::task::spawn_blocking(move || persist(&path, rows, events)).await;
            let succeeded = matches!(result, Ok(Ok(())));
            if let Ok(mut capture) = self.capture.write() {
                capture.failed = !succeeded;
                if succeeded {
                    capture.last_persisted_at_ms = Some(now_ms());
                }
            }
            if !succeeded {
                signals().dropped.fetch_add(pending, Ordering::Relaxed);
                super::super::diagnostics::warn("telemetry", "sidecar_write");
            }
        }
    }

    async fn query<T: Send + 'static>(
        &self,
        work: impl FnOnce(Connection) -> rusqlite::Result<T> + Send + 'static,
    ) -> Result<T, AdminError> {
        let permit = self
            .history_slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| AdminError::Busy)?;
        let path = self.path.clone();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let mut db = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
            db.busy_timeout(Duration::from_millis(100))?;
            let deadline = std::time::Instant::now() + Duration::from_secs(1);
            db.progress_handler(1_000, Some(move || std::time::Instant::now() >= deadline))?;
            work(db)
        })
        .await
        .map_err(|_| AdminError::Unavailable)?
        .map_err(|_| AdminError::Unavailable)
    }

    pub(super) async fn history(
        &self,
        scope: Scope,
        minutes: i64,
        peaks: bool,
    ) -> Result<Value, AdminError> {
        let key = scope.key();
        let from = now_ms() - minutes * 60_000;
        let bucket = (minutes * 60_000 / 360).max(if key == "broker" { 5_000 } else { 15_000 });
        self.query(move |db|{
            if peaks {
                return peak_history_on(&db, &key, from, bucket);
            }
            let mut stmt=db.prepare("SELECT time_ms,data FROM samples WHERE scope=?1 AND time_ms IN
                 (SELECT max(time_ms) FROM samples WHERE scope=?1 AND time_ms>=?2 GROUP BY time_ms/?3)
                 ORDER BY time_ms")?;
            let points=stmt.query_map(params![key,from,bucket],|row|Ok(json!({
                "timeMs":row.get::<_,i64>(0)?,"values":value(row.get::<_,String>(1)?)
            })))?.collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(json!({"scope":key,"fromMs":from,"bucketMs":bucket,"points":points}))
        }).await
    }

    pub(super) async fn overview_history(&self, minutes: i64) -> Result<Value, AdminError> {
        let bucket_ms = overview_bucket_ms(minutes)
            .ok_or(AdminError::Invalid("Unsupported overview time range."))?;
        let as_of_ms = now_ms();
        self.query(move |db| overview_history_on(&db, as_of_ms, minutes, bucket_ms))
            .await
    }

    pub(super) async fn diagnostics(&self, query: DiagnosticQuery) -> Result<Value, AdminError> {
        let now = now_ms();
        let capture = {
            let capture = self.capture.read().map_err(|_| AdminError::Unavailable)?;
            let capture = json!({
                "status": capture.status(now),
                "lastPersistedAtMs": capture.last_persisted_at_ms,
                "droppedEvents": signals().dropped.load(Ordering::Relaxed),
            });
            capture
        };
        let result = self.query(move |db| diagnostics_on(&db, query, now)).await;
        let mut response = match result {
            Ok(response) => response,
            Err(AdminError::Unavailable)
                if matches!(
                    capture["status"].as_str(),
                    Some("initializing" | "unavailable")
                ) =>
            {
                json!({"items":[],"nextBefore":null})
            }
            Err(error) => return Err(error),
        };
        response["capture"] = capture;
        Ok(response)
    }
}

// Keep each series' observed peak. Picking one row per interval can erase short incidents.
fn peak_history_on(
    db: &Connection,
    scope: &str,
    from: i64,
    bucket: i64,
) -> rusqlite::Result<Value> {
    let mut statement = db.prepare(
        "SELECT time_ms,data FROM samples WHERE scope=?1 AND time_ms>=?2 ORDER BY time_ms",
    )?;
    let mut rows = statement.query(params![scope, from])?;
    let mut points = BTreeMap::<i64, BTreeMap<String, f64>>::new();
    while let Some(row) = rows.next()? {
        let timestamp = row.get::<_, i64>(0)?.div_euclid(bucket) * bucket;
        let data = value(row.get(1)?);
        if let Some(fields) = data.as_object() {
            let peak = points.entry(timestamp).or_default();
            for (key, val) in fields {
                if let Some(val) = val.as_f64() {
                    peak.entry(key.clone())
                        .and_modify(|previous| *previous = previous.max(val))
                        .or_insert(val);
                }
            }
        }
    }
    let points: Vec<_> = points
        .into_iter()
        .map(|(time_ms, values)| Sample { time_ms, values })
        .collect();
    Ok(json!({"scope":scope,"fromMs":from,"bucketMs":bucket,"points":points,"aggregation":"peaks"}))
}

fn diagnostics_on(db: &Connection, query: DiagnosticQuery, now: i64) -> rusqlite::Result<Value> {
    let from = query
        .from_ms
        .unwrap_or_default()
        .max(now.saturating_sub(HISTORY_MS));
    let mut stmt = db.prepare(
        "SELECT id,time_ms,kind,trace_id,level,data FROM diagnostic
        WHERE kind=?1 AND (?2 IS NULL OR level=?2) AND (?3 IS NULL OR trace_id=?3)
        AND id<?4 AND time_ms>=?5 AND (?6 IS NULL OR time_ms<=?6)
        AND (?7 IS NULL OR json_extract(data, '$.component')=?7)
        ORDER BY id DESC LIMIT 101",
    )?;
    let mut items = stmt
        .query_map(
            params![
                query.kind,
                query.level,
                query.trace_id,
                query.before.unwrap_or(i64::MAX),
                from,
                query.to_ms,
                query.component
            ],
            |row| {
                Ok(json!({
                    "id":row.get::<_,i64>(0)?.to_string(),"timeMs":row.get::<_,i64>(1)?,
                    "kind":row.get::<_,String>(2)?,"traceId":row.get::<_,Option<String>>(3)?,
                    "level":row.get::<_,Option<String>>(4)?,"data":value(row.get::<_,String>(5)?)
                }))
            },
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let next = if items.len() == 101 {
        items.pop();
        items.last().map(|item| item["id"].clone())
    } else {
        None
    };
    Ok(json!({"items":items,"nextBefore":next}))
}

fn overview_bucket_ms(minutes: i64) -> Option<i64> {
    match minutes {
        15 => Some(30_000),
        60 => Some(60_000),
        360 => Some(120_000),
        1440 => Some(300_000),
        _ => None,
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct OverviewBucket {
    time_ms: i64,
    first_sample_at_ms: i64,
    last_sample_at_ms: i64,
    has_gaps: bool,
    values: BTreeMap<String, f64>,
}

fn overview_history_on(
    db: &Connection,
    as_of_ms: i64,
    minutes: i64,
    bucket_ms: i64,
) -> rusqlite::Result<Value> {
    let from = as_of_ms.div_euclid(bucket_ms) * bucket_ms + bucket_ms - minutes * 60_000;
    let mut statement = db.prepare(
        "SELECT time_ms,data FROM samples WHERE scope='broker' AND time_ms>=?1 AND time_ms<=?2
         ORDER BY time_ms",
    )?;
    let mut rows = statement.query(params![from, as_of_ms])?;
    let mut buckets = BTreeMap::new();
    let mut latest_sample_at_ms = None;
    let count_keys = OVERVIEW_COUNTERS.map(|name| format!("{name}/count"));
    while let Some(row) = rows.next()? {
        let sample_at_ms: i64 = row.get(0)?;
        latest_sample_at_ms = Some(sample_at_ms);
        let time_ms = sample_at_ms.div_euclid(bucket_ms) * bucket_ms;
        let bucket = buckets.entry(time_ms).or_insert_with(|| OverviewBucket {
            time_ms,
            first_sample_at_ms: sample_at_ms,
            last_sample_at_ms: sample_at_ms,
            has_gaps: false,
            values: BTreeMap::new(),
        });
        bucket.has_gaps |= sample_at_ms - bucket.last_sample_at_ms > MAX_SAMPLE_GAP_MS;
        bucket.last_sample_at_ms = sample_at_ms;
        let data = value(row.get(1)?);
        for key in &count_keys {
            if let Some(count) = data[key].as_f64() {
                if let Some(total) = bucket.values.get_mut(key) {
                    *total += count;
                } else {
                    bucket.values.insert(key.clone(), count);
                }
            } else {
                bucket.has_gaps = true;
            }
        }
    }
    Ok(json!({
        "scope": "broker",
        "bucketMs": bucket_ms,
        "asOfMs": as_of_ms,
        "latestSampleAtMs": latest_sample_at_ms,
        "points": buckets.into_values().collect::<Vec<_>>(),
    }))
}

fn value(text: String) -> Value {
    serde_json::from_str(&text).unwrap_or(Value::Null)
}

fn persist(
    path: &Path,
    rows: Vec<(String, i64, Value)>,
    events: Vec<Diagnostic>,
) -> rusqlite::Result<()> {
    let mut db = Connection::open(path)?;
    db.busy_timeout(Duration::from_millis(200))?;
    db.query_row("PRAGMA journal_mode=WAL", [], |row| row.get::<_, String>(0))?;
    db.pragma_update(None, "journal_size_limit", 4_194_304_i64)?;
    db.query_row("PRAGMA max_page_count=65536", [], |row| {
        row.get::<_, i64>(0)
    })?;
    db.execute_batch(
        "CREATE TABLE IF NOT EXISTS samples (
        scope TEXT NOT NULL,time_ms INTEGER NOT NULL,data TEXT NOT NULL, PRIMARY KEY(scope,time_ms)
    ); CREATE INDEX IF NOT EXISTS samples_time ON samples(time_ms);
    CREATE TABLE IF NOT EXISTS diagnostic (
        id INTEGER PRIMARY KEY AUTOINCREMENT,time_ms INTEGER NOT NULL,kind TEXT NOT NULL,
        trace_id TEXT,level TEXT,data TEXT NOT NULL
    ); CREATE INDEX IF NOT EXISTS diagnostic_kind ON diagnostic(kind,id);
    CREATE INDEX IF NOT EXISTS diagnostic_trace ON diagnostic(trace_id,id);
    CREATE INDEX IF NOT EXISTS diagnostic_time ON diagnostic(time_ms);",
    )?;
    let tx = db.transaction()?;
    let cutoff = now_ms() - HISTORY_MS;
    tx.execute("DELETE FROM samples WHERE time_ms<?1", [cutoff])?;
    tx.execute(
        "DELETE FROM diagnostic WHERE time_ms<?1 OR id <= (SELECT max(id) FROM diagnostic)-50000",
        [cutoff],
    )?;
    for (scope, time, value) in rows {
        tx.execute(
            "INSERT OR REPLACE INTO samples(scope,time_ms,data) VALUES (?1,?2,?3)",
            params![scope, time, value.to_string()],
        )?;
    }
    for event in events {
        tx.execute(
            "INSERT INTO diagnostic(time_ms,kind,trace_id,level,data) VALUES(?1,?2,?3,?4,?5)",
            params![
                event.time_ms,
                event.kind,
                event.trace_id,
                event.level,
                event.data.to_string()
            ],
        )?;
    }
    tx.commit()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn history_preserves_each_series_peak_without_filling_gaps() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("peaks.sqlite");
        let interval = 240_000;
        let start = now_ms().div_euclid(interval) * interval - 3 * interval;
        persist(
            &path,
            vec![
                (
                    "broker".into(),
                    start + 5_000,
                    json!({"http.server_errors/s": 2, "queue.wait": 1}),
                ),
                (
                    "broker".into(),
                    start + 10_000,
                    json!({"http.server_errors/s": 0, "queue.wait": 3}),
                ),
                (
                    "demo/queue/jobs".into(),
                    start + 10_000,
                    json!({"ready": 20}),
                ),
                (
                    "broker".into(),
                    start + 2 * interval + 5_000,
                    json!({"queue.wait": null}),
                ),
            ],
            vec![],
        )
        .unwrap();
        let db = Connection::open(path).unwrap();
        let history = peak_history_on(&db, "broker", start, interval).unwrap();
        assert_eq!(
            history["points"],
            json!([
                {"timeMs": start, "values": {"http.server_errors/s": 2.0, "queue.wait": 3.0}},
                {"timeMs": start + 2 * interval, "values": {}}
            ])
        );
        assert_eq!(history["aggregation"], "peaks");
    }

    #[test]
    fn overview_history_sums_events_inside_every_bucket_size() {
        let dir = tempfile::tempdir().unwrap();
        let start = now_ms().div_euclid(600_000) * 600_000 - 600_000;
        let count = |publishes| {
            let mut values = json!({});
            for name in OVERVIEW_COUNTERS {
                values[format!("{name}/count")] = json!(0);
            }
            values["messages.created/count"] = json!(publishes);
            values
        };
        for (minutes, bucket_ms) in [(15, 30_000), (60, 60_000), (360, 120_000), (1440, 300_000)] {
            assert_eq!(overview_bucket_ms(minutes), Some(bucket_ms));
            let path = dir.path().join(format!("{minutes}.sqlite"));
            let broker = "broker".to_owned();
            let as_of_ms = start + 2 * bucket_ms + 15_000;
            persist(
                &path,
                vec![
                    (broker.clone(), start - 86_400_000, count(100)),
                    (broker.clone(), start + 5_000, count(3)),
                    (broker.clone(), start + 10_000, count(2)),
                    (broker.clone(), start + 15_000, count(0)),
                    ("demo/queue/jobs".into(), start + 20_000, count(100)),
                    (
                        broker.clone(),
                        start + 2 * bucket_ms + 5_000,
                        json!({"messages.created/s": 0.4}),
                    ),
                    (broker.clone(), start + 2 * bucket_ms + 10_000, count(0)),
                    (broker, as_of_ms + 1, count(100)),
                ],
                vec![],
            )
            .unwrap();
            let db = Connection::open(path).unwrap();
            let history = overview_history_on(&db, as_of_ms, minutes, bucket_ms).unwrap();
            assert_eq!(history["bucketMs"], bucket_ms);
            assert_eq!(history["latestSampleAtMs"], as_of_ms - 5_000);
            let points = history["points"].as_array().unwrap();
            assert_eq!(points.len(), 2);
            assert_eq!(points[0]["timeMs"], start);
            assert_eq!(points[0]["values"]["messages.created/count"], 5.0);
            assert_eq!(points[0]["hasGaps"], false);
            assert_eq!(points[1]["timeMs"], start + 2 * bucket_ms);
            assert_eq!(points[1]["values"]["messages.created/count"], 0.0);
            assert_eq!(points[1]["hasGaps"], true);
        }
        assert_eq!(overview_bucket_ms(30), None);
    }
}
