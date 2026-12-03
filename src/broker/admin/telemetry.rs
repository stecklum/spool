use std::{
    collections::{BTreeMap, VecDeque},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, OnceLock, RwLock},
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
    AdminError,
    configuration::Active,
    inspect::{self, Reader, Scope},
    now_ms,
};

const HISTORY_MS: i64 = 86_400_000;
pub(crate) const INTERVAL: Duration = Duration::from_secs(5);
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
}

fn enqueue(event: Diagnostic) {
    if let Ok(mut queue) = signals().diagnostics.try_lock() {
        if queue.len() == MAX_PENDING {
            queue.pop_front();
        }
        queue.push_back(event);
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

fn http_group<'a>(attributes: impl Iterator<Item = &'a KeyValue>) -> &'static str {
    let route = attributes
        .filter(|attribute| attribute.key.as_str() == "http.route")
        .find_map(|attribute| match &attribute.value {
            opentelemetry::Value::String(route) => Some(route.as_str()),
            _ => None,
        });
    match route {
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
                    if seconds > 0.0 {
                        for point in sum.data_points() {
                            let key = match name {
                                "http.requests" => {
                                    format!("{}.requests/s", http_group(point.attributes()))
                                }
                                "http.requests.rejected" => {
                                    format!("{}.rejected/s", http_group(point.attributes()))
                                }
                                _ => format!("{name}/s"),
                            };
                            *values.entry(key).or_default() += point.value() as f64 / seconds;
                        }
                    }
                }
                AggregatedMetrics::U64(MetricData::Gauge(gauge))
                    if matches!(name, "ready" | "storage.channel.used") =>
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
        ] {
            values.entry(rate.to_owned()).or_insert(0.0);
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
            enqueue(Diagnostic {
                time_ms: millis(span.start_time),
                kind: "trace",
                trace_id: Some(trace.to_string()),
                level: None,
                data: json!({"name":span.name,"spanId":span.span_context.span_id().to_string(),
                    "parentSpanId":span.parent_span_id.to_string(),
                    "durationMs":span.end_time.duration_since(span.start_time).unwrap_or_default().as_secs_f64()*1000.0,
                    "attributes":attributes}),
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
                            "http.response.status_code" | "failed_samples" | "revision",
                            AnyValue::Int(value),
                        ) => Some(value.to_string()),
                        ("duration_ms", AnyValue::Double(value)) => Some(format!("{value:.2}")),
                        _ => None,
                    }?;
                    Some((key.as_str(), value))
                })
                .collect::<BTreeMap<_, _>>();
            enqueue(Diagnostic {
                time_ms: record.timestamp().map(millis).unwrap_or_else(now_ms),
                kind: "log",
                trace_id: record
                    .trace_context()
                    .map(|context| context.trace_id.to_string()),
                level: Some(level),
                data: json!({"target":target.as_ref(),"message":message,"fields":fields}),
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

#[derive(Clone)]
pub(super) struct Telemetry {
    path: PathBuf,
    reader: Reader,
    history_slots: Arc<Semaphore>,
    live: Arc<Mutex<BTreeMap<String, (i64, Value)>>>,
}

impl Telemetry {
    pub(super) fn new(db: &Path, reader: Reader) -> Self {
        let mut path = db.as_os_str().to_owned();
        path.push(".telemetry.sqlite");
        Self {
            path: path.into(),
            reader,
            history_slots: Arc::new(Semaphore::new(2)),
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
        if key != "broker" {
            let cached = self
                .live
                .lock()
                .map_err(|_| AdminError::Unavailable)?
                .get(&key)
                .filter(|(ts, _)| time - *ts < 4_000)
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
                            Ok(Some((now_ms(), inspect::counts(&tx, &scope)?)))
                        })
                        .await
                }
            };
            target_status = Some(match &point {
                Ok(Some(_)) => "fresh",
                Ok(None) => "missing",
                Err(_) => "unavailable",
            });
            if let Ok(Some((timestamp, value))) = point {
                let mut live = self.live.lock().map_err(|_| AdminError::Unavailable)?;
                if live.len() >= 64 {
                    live.retain(|_, (ts, _)| time - *ts < 10_000);
                }
                if live.len() < 64 {
                    live.insert(key.clone(), (timestamp, value.clone()));
                }
                sampled = Some(timestamp);
                target = Some(value);
            }
        }
        Ok(
            json!({"scope":key,"timeMs":time,"global":global,"target":target,"targetAtMs":sampled,"targetStatus":target_status}),
        )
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
            let path = self.path.clone();
            let result = tokio::task::spawn_blocking(move || persist(&path, rows, events)).await;
            if !matches!(result, Ok(Ok(()))) {
                tracing::warn!(
                    category = "local_telemetry",
                    "Console telemetry history could not be written"
                );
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

    pub(super) async fn history(&self, scope: Scope, minutes: i64) -> Result<Value, AdminError> {
        let key = scope.key();
        let from = now_ms() - minutes * 60_000;
        let bucket = (minutes * 60_000 / 360).max(if key == "broker" { 5_000 } else { 15_000 });
        self.query(move |db|{
            let mut stmt=db.prepare("SELECT time_ms,data FROM samples WHERE scope=?1 AND time_ms IN
                 (SELECT max(time_ms) FROM samples WHERE scope=?1 AND time_ms>=?2 GROUP BY time_ms/?3)
                 ORDER BY time_ms")?;
            let points=stmt.query_map(params![key,from,bucket],|row|Ok(json!({
                "timeMs":row.get::<_,i64>(0)?,"values":value(row.get::<_,String>(1)?)
            })))?.collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(json!({"scope":key,"fromMs":from,"bucketMs":bucket,"points":points}))
        }).await
    }

    pub(super) async fn diagnostics(
        &self,
        kind: String,
        level: Option<String>,
        trace: Option<String>,
        before: i64,
    ) -> Result<Value, AdminError> {
        self.query(move|db|{
            let mut stmt=db.prepare("SELECT id,time_ms,kind,trace_id,level,data FROM diagnostic
                WHERE kind=?1 AND (?2 IS NULL OR level=?2) AND (?3 IS NULL OR trace_id=?3)
                AND id<?4 AND time_ms>=?5 ORDER BY id DESC LIMIT 101")?;
            let mut items=stmt.query_map(params![kind,level,trace,before,now_ms()-HISTORY_MS],|row|Ok(json!({
                "id":row.get::<_,i64>(0)?.to_string(),"timeMs":row.get::<_,i64>(1)?,
                "kind":row.get::<_,String>(2)?,"traceId":row.get::<_,Option<String>>(3)?,
                "level":row.get::<_,Option<String>>(4)?,"data":value(row.get::<_,String>(5)?)
            })))?.collect::<rusqlite::Result<Vec<_>>>()?;
            let next=if items.len()==101 {items.pop();items.last().map(|item|item["id"].clone())} else {None};
            Ok(json!({"items":items,"nextBefore":next}))
        }).await
    }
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
