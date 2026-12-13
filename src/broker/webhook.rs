use super::security::authorization::ConsumerAccess;
use std::{
    fmt,
    time::{Duration, SystemTime},
};

use futures_util::future::join_all;
use tokio_util::sync::CancellationToken;
use tracing::Instrument;

use super::{
    delivery::{DeliveryTarget, LeaseSettlement, LeasedDelivery},
    message::EntityName,
    store::{StoreError, actor::MessageStoreHandle},
};

mod transport;
pub(crate) use transport::{WebhookError, WebhookTransport};

#[cfg(test)]
mod tests;

const MAX_BATCH_SIZE: usize = 4;
const MAX_ATTEMPT_DURATION: Duration = Duration::from_secs(5);
const SETTLEMENT_BUFFER: Duration = Duration::from_millis(250);
const RECEIVE_WAIT: Duration = Duration::from_secs(1);

#[derive(Clone)]
pub(crate) struct WebhookBinding {
    namespace: EntityName,
    target: DeliveryTarget,
    endpoint: reqwest::Url,
}

impl WebhookBinding {
    pub(crate) fn try_new(
        namespace: EntityName,
        target: DeliveryTarget,
        endpoint: &str,
    ) -> Result<Self, WebhookConfigError> {
        let endpoint = reqwest::Url::parse(endpoint)
            .map_err(|_| WebhookConfigError::InvalidEndpoint("delivery url could not be parsed"))?;
        if !matches!(endpoint.scheme(), "http" | "https")
            || endpoint.host_str().is_none()
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
        {
            return Err(WebhookConfigError::InvalidEndpoint(
                "delivery URL must use HTTP(S), include a host and contain no credentials",
            ));
        }
        if endpoint.fragment().is_some() {
            return Err(WebhookConfigError::InvalidEndpoint(
                "delivery URL must contain no fragment",
            ));
        }
        Ok(Self {
            namespace,
            target,
            endpoint,
        })
    }

    pub(crate) fn namespace(&self) -> &EntityName {
        &self.namespace
    }

    pub(crate) fn target(&self) -> &DeliveryTarget {
        &self.target
    }

    pub(crate) fn endpoint(&self) -> &reqwest::Url {
        &self.endpoint
    }
}

pub(crate) struct WebhookSettings {
    batch_size: usize,
    max_attempt_duration: Duration,
}

impl WebhookSettings {
    #[allow(
        dead_code,
        reason = "Supports programmatic settings; the broker runtime uses defaults"
    )]
    pub(crate) fn try_new(
        batch_size: usize,
        max_attempt_duration: Duration,
    ) -> Result<Self, WebhookConfigError> {
        if !(1..=MAX_BATCH_SIZE).contains(&batch_size) {
            return Err(WebhookConfigError::BatchSizeOutOfRange);
        }
        if max_attempt_duration.is_zero() || max_attempt_duration > MAX_ATTEMPT_DURATION {
            return Err(WebhookConfigError::AttemptDurationOutOfRange);
        }
        Ok(Self {
            batch_size,
            max_attempt_duration,
        })
    }

    pub(crate) fn batch_size(&self) -> usize {
        self.batch_size
    }

    pub(crate) fn max_attempt_duration(&self) -> Duration {
        self.max_attempt_duration
    }
}

impl Default for WebhookSettings {
    fn default() -> Self {
        Self {
            batch_size: MAX_BATCH_SIZE,
            max_attempt_duration: MAX_ATTEMPT_DURATION,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum WebhookConfigError {
    InvalidEndpoint(&'static str),
    BatchSizeOutOfRange,
    AttemptDurationOutOfRange,
}

impl fmt::Display for WebhookConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::InvalidEndpoint(reason) => reason,
            Self::BatchSizeOutOfRange => "webhook batch size must be in 1..=4",
            Self::AttemptDurationOutOfRange => {
                "webhook attempt duration must be positive and at most 5 seconds"
            }
        })
    }
}

impl std::error::Error for WebhookConfigError {}

fn idempotency_key(delivery: &LeasedDelivery) -> String {
    format!(
        "spool:{}:{}",
        delivery.namespace().as_str(),
        delivery.id().as_u64()
    )
}

fn attempt_budget(
    expires_at: SystemTime,
    now: SystemTime,
    max_attempt_duration: Duration,
) -> Option<Duration> {
    expires_at
        .duration_since(now)
        .ok()?
        .checked_sub(SETTLEMENT_BUFFER)
        .map(|remaining| remaining.min(max_attempt_duration))
        .filter(|budget| !budget.is_zero())
}

pub(crate) struct WebhookAdapter {
    store: MessageStoreHandle,
    binding: WebhookBinding,
    access: ConsumerAccess,
    transport: WebhookTransport,
    metrics: super::metrics::BrokerMetrics,
    settings: WebhookSettings,
    #[cfg(test)]
    settlement_errors: Option<tokio::sync::mpsc::UnboundedSender<()>>,
}

impl WebhookAdapter {
    pub(crate) fn new(
        store: MessageStoreHandle,
        binding: WebhookBinding,
        settings: WebhookSettings,
    ) -> Result<Self, WebhookError> {
        Self::with_access(store, binding, settings, ConsumerAccess::Trusted)
    }

    pub(crate) fn new_scoped(
        store: MessageStoreHandle,
        binding: WebhookBinding,
        settings: WebhookSettings,
    ) -> Result<Self, WebhookError> {
        let access = ConsumerAccess::for_webhook(binding.namespace(), binding.target());
        Self::with_access(store, binding, settings, access)
    }

    fn with_access(
        store: MessageStoreHandle,
        binding: WebhookBinding,
        settings: WebhookSettings,
        access: ConsumerAccess,
    ) -> Result<Self, WebhookError> {
        let transport = WebhookTransport::new(binding.endpoint().clone())?;
        Ok(Self {
            store,
            binding,
            access,
            transport,
            metrics: super::metrics::BrokerMetrics::new(&super::metrics::meter()),
            settings,
            #[cfg(test)]
            settlement_errors: None,
        })
    }

    pub(crate) async fn run(self, shutdown: CancellationToken) -> Result<(), StoreError> {
        // An in-flight Receive can already own leases. Drain the entire batch.
        while !shutdown.is_cancelled() {
            self.process_once().await?;
        }
        Ok(())
    }

    async fn process_once(&self) -> Result<usize, StoreError> {
        let deliveries = self
            .store
            .receive_webhook(
                self.access.clone(),
                self.binding.namespace().clone(),
                self.binding.target().clone(),
                self.settings.batch_size(),
                RECEIVE_WAIT,
            )
            .await?;
        let count = deliveries.len();
        for result in join_all(
            deliveries
                .into_iter()
                .map(|delivery| self.process_delivery(delivery)),
        )
        .await
        {
            result?;
        }
        Ok(count)
    }

    async fn process_delivery(&self, delivery: LeasedDelivery) -> Result<(), StoreError> {
        let span = tracing::info_span!(
            "spool.broker.webhook.attempt",
            namespace = delivery.namespace().as_str(),
            message_id = delivery.message().id().as_u64(),
            delivery_id = delivery.id().as_u64(),
            attempt_count = delivery.attempt_count().get(),
            http_status = tracing::field::Empty,
            settlement = tracing::field::Empty,
        );
        async {
            let span = tracing::Span::current();
            let lease = delivery.lease();
            let Some(budget) = attempt_budget(
                lease.expires_at(),
                SystemTime::now(),
                self.settings.max_attempt_duration(),
            ) else {
                span.record("settlement", "recovery");
                tracing::debug!("insufficient lease time for webhook attempt");
                return Ok(());
            };

            let started = std::time::Instant::now();
            let (success, outcome) = match self.transport.deliver(&delivery, budget).await {
                Ok(status) => {
                    span.record("http_status", status.as_u16());
                    if !status.is_success() {
                        let reason = match status.as_u16() / 100 {
                            3 => "http_3xx",
                            4 => "http_4xx",
                            5 => "http_5xx",
                            _ => "http_other",
                        };
                        self.metrics.webhook_failure(reason);
                    }
                    (
                        status.is_success(),
                        if status.is_success() {
                            "delivered"
                        } else {
                            "http_error"
                        },
                    )
                }
                Err(error) => {
                    let reason = match error {
                        WebhookError::ClientBuild | WebhookError::RequestBuild => "request_invalid",
                        WebhookError::Network => "network",
                        WebhookError::Timeout => "timeout",
                    };
                    self.metrics.webhook_failure(reason);
                    (false, "transport_error")
                }
            };
            self.metrics.webhook(outcome, started.elapsed());
            let settlement =
                LeaseSettlement::new(delivery.namespace().clone(), delivery.id(), lease.token());
            let result = if success {
                span.record("settlement", "complete");
                self.store.complete(self.access.clone(), settlement).await
            } else {
                span.record("settlement", "abandon");
                self.store.abandon(self.access.clone(), settlement).await
            };
            match result {
                Err(StoreError::LeaseLost) => {
                    tracing::debug!("webhook lease lost during processing");
                    Ok(())
                }
                Err(error) => {
                    tracing::debug!("webhook settlement failed");
                    #[cfg(test)]
                    if let Some(observed) = &self.settlement_errors {
                        let _ = observed.send(());
                    }
                    Err(error)
                }
                Ok(()) => Ok(()),
            }
        }
        .instrument(span)
        .await
    }
}
