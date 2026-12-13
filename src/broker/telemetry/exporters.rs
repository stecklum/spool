use super::{OVERVIEW_COUNTERS, now_ms};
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
use serde::Serialize;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
const MAX_PENDING: usize = 2048;
const TRACE_RATE: f64 = 0.1;

#[derive(Debug, Default)]
pub(crate) struct Signals {
    pub(super) metrics: RwLock<Option<Sample>>,
    pub(super) diagnostics: Mutex<VecDeque<Diagnostic>>,
    pub(super) dropped: AtomicU64,
}

fn enqueue(signals: &Signals, event: Diagnostic) {
    if let Ok(mut queue) = signals.diagnostics.try_lock() {
        if queue.len() == MAX_PENDING {
            queue.pop_front();
            signals.dropped.fetch_add(1, Ordering::Relaxed);
        }
        queue.push_back(event);
    } else {
        signals.dropped.fetch_add(1, Ordering::Relaxed);
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Sample {
    pub(super) time_ms: i64,
    pub(super) values: BTreeMap<String, f64>,
}

#[derive(Debug)]
pub(super) struct Diagnostic {
    pub(super) time_ms: i64,
    pub(super) kind: &'static str,
    pub(super) trace_id: Option<String>,
    pub(super) level: Option<&'static str>,
    pub(super) data: Value,
}

#[derive(Debug)]
pub(crate) struct MetricTap(pub(crate) Arc<Signals>);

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
        Some(crate::broker::metrics::RECEIVE_HTTP_ROUTE) => "http.receive",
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
        if let Ok(mut last) = self.0.metrics.write() {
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
pub(crate) struct TraceTap(pub(crate) Arc<Signals>);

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
            enqueue(
                &self.0,
                Diagnostic {
                    time_ms: millis(span.start_time),
                    kind: "trace",
                    trace_id: Some(trace.to_string()),
                    level: None,
                    data: json!({"name":span.name,"spanId":span.span_context.span_id().to_string(),
                    "parentSpanId":span.parent_span_id.to_string(),
                    "durationMs":span.end_time.duration_since(span.start_time).unwrap_or_default().as_secs_f64()*1000.0,
                    "attributes":attributes,"component":component}),
                },
            );
        }
        Ok(())
    }
}

#[derive(Debug)]
pub(crate) struct LogTap(pub(crate) Arc<Signals>);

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
            enqueue(
                &self.0,
                Diagnostic {
                    time_ms: record.timestamp().map(millis).unwrap_or_else(now_ms),
                    kind: "log",
                    trace_id: record
                        .trace_context()
                        .map(|context| context.trace_id.to_string()),
                    level: Some(level),
                    data: json!({"target":target.as_ref(),"message":message,"fields":fields,"component":component}),
                },
            );
        }
        Ok(())
    }
}

fn millis(time: SystemTime) -> i64 {
    time.duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}
