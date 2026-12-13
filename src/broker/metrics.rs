use std::time::Duration;

use opentelemetry::{
    KeyValue, global,
    metrics::{Counter, Histogram, Meter},
};

pub(super) const RECEIVE_HTTP_ROUTE: &str = "/v1/namespaces/{namespace}/receive";

const STORAGE_BUCKETS: &[f64] = &[
    0.00005, 0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.5, 1.0, 5.0,
];
const HTTP_BUCKETS: &[f64] = &[
    0.00025, 0.001, 0.005, 0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 20.0, 30.0, 35.0,
];

#[derive(Clone)]
pub(super) struct BrokerMetrics {
    pub(super) retention_messages_deleted: Counter<u64>,
    pub(super) retention_deliveries_deleted: Counter<u64>,
    pub(super) retention_messages_scanned: Counter<u64>,
    pub(super) retention_batches: Counter<u64>,
    pub(super) retention_failures: Counter<u64>,
    pub(super) retention_batch_duration: Histogram<f64>,
    pub(super) messages_created: Counter<u64>,
    pub(super) messages_deduplicated: Counter<u64>,
    pub(super) deliveries_created: Counter<u64>,
    pub(super) received: Counter<u64>,
    pub(super) completed: Counter<u64>,
    pub(super) renewed: Counter<u64>,
    pub(super) abandoned: Counter<u64>,
    pub(super) retry_delay: Histogram<f64>,
    pub(super) retries_scheduled: Counter<u64>,
    pub(super) dead_lettered: Counter<u64>,
    pub(super) lease_lost: Counter<u64>,
    pub(super) command_duration: Histogram<f64>,
    pub(super) queue_wait: Histogram<f64>,
    http_requests: Counter<u64>,
    http_duration: Histogram<f64>,
    http_rejected: Counter<u64>,
    http_client_rejections: Counter<u64>,
    http_server_errors: Counter<u64>,
    receive_outcomes: Counter<u64>,
    storage_failures: Counter<u64>,
    webhook_failures: Counter<u64>,
    webhook_attempts: Counter<u64>,
    webhook_duration: Histogram<f64>,
}

pub(super) fn meter() -> Meter {
    global::meter("spool.broker")
}

impl BrokerMetrics {
    pub(super) fn new(meter: &Meter) -> Self {
        let counter = |name: &str| meter.u64_counter(format!("spool.broker.{name}")).build();
        let duration = |name: &str, buckets: &[f64]| {
            meter
                .f64_histogram(format!("spool.broker.{name}"))
                .with_unit("s")
                .with_boundaries(buckets.to_vec())
                .build()
        };
        Self {
            retention_messages_deleted: counter("retention.messages.deleted"),
            retention_deliveries_deleted: counter("retention.deliveries.deleted"),
            retention_messages_scanned: counter("retention.messages.scanned"),
            retention_batches: counter("retention.batches"),
            retention_failures: counter("retention.failures"),
            retention_batch_duration: duration("retention.batch.duration", STORAGE_BUCKETS),
            messages_created: counter("messages.created"),
            messages_deduplicated: counter("messages.deduplicated"),
            deliveries_created: counter("deliveries.created"),
            received: counter("deliveries.received"),
            completed: counter("deliveries.completed"),
            renewed: counter("deliveries.renewed"),
            abandoned: counter("deliveries.abandoned"),
            retry_delay: duration(
                "deliveries.retry_delay",
                &[
                    1., 2., 4., 8., 15., 30., 60., 120., 300., 900., 3600., 14400., 43200., 86400.,
                ],
            ),
            retries_scheduled: counter("deliveries.retries_scheduled"),
            dead_lettered: counter("deliveries.dead_lettered"),
            lease_lost: counter("deliveries.lease_lost"),
            command_duration: duration("storage.command.duration", STORAGE_BUCKETS),
            queue_wait: duration("storage.command.queue_wait", STORAGE_BUCKETS),
            http_requests: counter("http.requests"),
            http_duration: duration("http.request.duration", HTTP_BUCKETS),
            http_rejected: counter("http.requests.rejected"),
            http_client_rejections: counter("http.client_rejections"),
            http_server_errors: counter("http.server_errors"),
            receive_outcomes: counter("http.receive.outcomes"),
            storage_failures: counter("storage.command.failures"),
            webhook_failures: counter("webhook.failures"),
            webhook_attempts: counter("webhook.attempts"),
            webhook_duration: duration("webhook.attempt.duration", HTTP_BUCKETS),
        }
    }

    pub(super) fn http(&self, route: String, status: u16, elapsed: Duration) {
        let attributes = [
            KeyValue::new("http.route", route),
            KeyValue::new("http.response.status_code", i64::from(status)),
        ];
        self.http_requests.add(1, &attributes);
        self.http_duration
            .record(elapsed.as_secs_f64(), &attributes);
        if (400..500).contains(&status) || status == 503 {
            self.http_rejected.add(1, &attributes);
        }
        if (400..500).contains(&status) {
            self.http_client_rejections.add(1, &attributes);
        }
        if (500..600).contains(&status) {
            self.http_server_errors.add(1, &attributes);
        }
    }

    pub(super) fn receive_result(&self, outcome: &'static str) {
        self.receive_outcomes
            .add(1, &[KeyValue::new("outcome", outcome)]);
    }

    pub(super) fn storage_failure(
        &self,
        operation: &'static str,
        error: &super::store::StoreError,
    ) {
        if let Some(reason) = error.diagnostic_reason() {
            self.storage_failures.add(
                1,
                &[
                    KeyValue::new("operation", operation),
                    KeyValue::new("reason", reason),
                ],
            );
            super::diagnostics::warn("storage", reason);
        }
    }

    pub(super) fn webhook_failure(&self, reason: &'static str) {
        self.webhook_failures
            .add(1, &[KeyValue::new("reason", reason)]);
        super::diagnostics::warn("webhook", reason);
    }

    pub(super) fn webhook(&self, outcome: &'static str, elapsed: Duration) {
        let attributes = [KeyValue::new("outcome", outcome)];
        self.webhook_attempts.add(1, &attributes);
        self.webhook_duration
            .record(elapsed.as_secs_f64(), &attributes);
    }
}
