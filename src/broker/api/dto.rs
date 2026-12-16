use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::http::StatusCode;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde::{Deserialize, Serialize};

use crate::broker::{
    delivery::{
        CompleteResult, CompleteStatus, DeadLetter, DeliveryId, DeliveryTarget, Lease,
        LeaseSettlement, LeaseToken, LeasedDelivery,
    },
    message::{
        EntityName, MAX_PAYLOAD_BYTES, MessageError, MessageHeaders, MessageMetadata, MessageTtl,
        NewMessage, PublishTarget, StoredMessage,
    },
    publish::PublishOutcome,
    resource::{Page, SubscriptionDefinition},
    security::{ApiKeyId, ApiKeyInfo, IssuedApiKey},
};

use super::error::ApiError;

const MAX_ENCODED_PAYLOAD: usize = MAX_PAYLOAD_BYTES.div_ceil(3) * 4;
use crate::broker::limits::HTTP_BATCH_SIZE;
const MAX_WAIT_MS: u64 = 30_000;

#[derive(Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum PublishTargetDto {
    Queue { name: String },
    Topic { name: String },
}

impl TryFrom<PublishTargetDto> for PublishTarget {
    type Error = MessageError;

    fn try_from(value: PublishTargetDto) -> Result<Self, Self::Error> {
        match value {
            PublishTargetDto::Queue { name } => Ok(Self::Queue(name.parse()?)),
            PublishTargetDto::Topic { name } => Ok(Self::Topic(name.parse()?)),
        }
    }
}

impl From<&PublishTarget> for PublishTargetDto {
    fn from(value: &PublishTarget) -> Self {
        match value {
            PublishTarget::Queue(name) => Self::Queue {
                name: name.as_str().into(),
            },
            PublishTarget::Topic(name) => Self::Topic {
                name: name.as_str().into(),
            },
        }
    }
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum DeliveryTargetDto {
    Queue { name: String },
    Subscription { topic: String, subscription: String },
}

impl TryFrom<DeliveryTargetDto> for DeliveryTarget {
    type Error = MessageError;

    fn try_from(value: DeliveryTargetDto) -> Result<Self, Self::Error> {
        match value {
            DeliveryTargetDto::Queue { name } => Ok(Self::Queue(name.parse()?)),
            DeliveryTargetDto::Subscription {
                topic,
                subscription,
            } => Ok(Self::Subscription {
                topic: topic.parse()?,
                subscription: subscription.parse()?,
            }),
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct PublishRequest {
    target: PublishTargetDto,
    subject: String,
    content_type: String,
    payload_base64: String,
    #[serde(default)]
    headers: Vec<(String, String)>,
    correlation_id: Option<String>,
    deduplication_key: Option<String>,
    ordering_key: Option<String>,
    ttl_ms: Option<u64>,
    scheduled_at_unix_ms: Option<i64>,
}

impl TryFrom<PublishRequest> for NewMessage {
    type Error = ApiError;

    fn try_from(request: PublishRequest) -> Result<Self, Self::Error> {
        if request.payload_base64.len() > MAX_ENCODED_PAYLOAD {
            return Err(ApiError::PayloadTooLarge);
        }
        let payload = STANDARD
            .decode(request.payload_base64)
            .map_err(|_| ApiError::InvalidPayloadEncoding)?;
        let target = request.target.try_into()?;
        let subject = request.subject.parse()?;
        let content_type = request
            .content_type
            .parse()
            .map_err(|_| ApiError::InvalidRequest)?;
        let headers = MessageHeaders::try_from_publish_entries(request.headers)?;
        let metadata =
            MessageMetadata::try_new(headers, request.correlation_id, request.deduplication_key)?;
        let mut message =
            NewMessage::try_new(target, subject, content_type, payload.into(), metadata)?;
        if let Some(key) = request.ordering_key {
            message = message.with_ordering_key(key)?;
        }
        if let Some(ttl) = request.ttl_ms {
            message = message.with_ttl(MessageTtl::try_from(ttl)?);
        }
        if let Some(schedule) = request.scheduled_at_unix_ms {
            message = message.with_schedule(schedule);
        }
        Ok(message)
    }
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum OutcomeDto {
    Created,
    Existing,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct PublishResponse {
    outcome: OutcomeDto,
    message_id: String,
    accepted_at_unix_ms: i64,
    delivery_count: usize,
}

impl PublishResponse {
    pub(super) fn from_outcome(outcome: PublishOutcome) -> Result<(StatusCode, Self), ApiError> {
        let (status, outcome, receipt) = match outcome {
            PublishOutcome::Created(receipt) => (StatusCode::CREATED, OutcomeDto::Created, receipt),
            PublishOutcome::Existing(receipt) => (StatusCode::OK, OutcomeDto::Existing, receipt),
        };
        Ok((
            status,
            Self {
                outcome,
                message_id: receipt.message_id().as_u64().to_string(),
                accepted_at_unix_ms: unix_millis(receipt.accepted_at())?,
                delivery_count: receipt.delivery_count(),
            },
        ))
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct MessageDto {
    message_id: String,
    target: PublishTargetDto,
    subject: String,
    content_type: String,
    payload_base64: String,
    headers: Vec<(String, String)>,
    correlation_id: Option<String>,
    deduplication_key: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    ordering_key: Option<String>,
    ttl_ms: Option<u64>,
    accepted_at_unix_ms: i64,
}

impl TryFrom<&StoredMessage> for MessageDto {
    type Error = ApiError;

    fn try_from(stored: &StoredMessage) -> Result<Self, Self::Error> {
        let message = stored.message();
        let metadata = message.metadata();
        Ok(Self {
            message_id: stored.id().as_u64().to_string(),
            target: message.target().into(),
            subject: message.subject().as_str().into(),
            content_type: message.content_type().to_string(),
            payload_base64: STANDARD.encode(message.payload()),
            headers: metadata
                .headers()
                .values()
                .iter()
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect(),
            correlation_id: metadata.correlation_id().clone(),
            ordering_key: message.ordering_key().map(str::to_owned),
            deduplication_key: metadata.deduplication_key().clone(),
            ttl_ms: message.ttl().map(MessageTtl::as_millis),
            accepted_at_unix_ms: unix_millis(stored.accepted_at())?,
        })
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct LeaseDto {
    token: String,
    expires_at_unix_ms: i64,
}

impl TryFrom<Lease> for LeaseDto {
    type Error = ApiError;

    fn try_from(lease: Lease) -> Result<Self, Self::Error> {
        Ok(Self {
            token: lease.token().to_wire_string(),
            expires_at_unix_ms: unix_millis(lease.expires_at())?,
        })
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct LeasedDeliveryDto {
    delivery_id: String,
    attempt_count: u64,
    lease: LeaseDto,
    message: MessageDto,
}

impl TryFrom<LeasedDelivery> for LeasedDeliveryDto {
    type Error = ApiError;

    fn try_from(delivery: LeasedDelivery) -> Result<Self, Self::Error> {
        Ok(Self {
            delivery_id: delivery.id().as_u64().to_string(),
            attempt_count: delivery.attempt_count().get(),
            lease: delivery.lease().try_into()?,
            message: delivery.message().try_into()?,
        })
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct DeadLetterDto {
    delivery_id: String,
    attempt_count: u64,
    reason: &'static str,
    dead_lettered_at_unix_ms: i64,
    message: MessageDto,
}

impl TryFrom<DeadLetter> for DeadLetterDto {
    type Error = ApiError;

    fn try_from(letter: DeadLetter) -> Result<Self, Self::Error> {
        Ok(Self {
            delivery_id: letter.id().as_u64().to_string(),
            attempt_count: letter.attempt_count(),
            reason: letter.reason().as_str(),
            dead_lettered_at_unix_ms: unix_millis(letter.dead_lettered_at())?,
            message: letter.message().try_into()?,
        })
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct NameDto {
    pub(super) name: String,
}

impl From<EntityName> for NameDto {
    fn from(name: EntityName) -> Self {
        Self {
            name: name.as_str().to_owned(),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PageQuery {
    #[serde(default = "default_page_limit")]
    limit: usize,
    after: Option<String>,
}

fn default_page_limit() -> usize {
    50
}

impl PageQuery {
    pub(super) fn into_parameters(self) -> Result<(Option<EntityName>, usize), ApiError> {
        let after = self.after.as_deref().map(str::parse).transpose()?;
        Ok((after, self.limit))
    }

    pub(super) fn into_api_key_parameters(self) -> Result<(Option<ApiKeyId>, usize), ApiError> {
        let after = self
            .after
            .as_deref()
            .map(ApiKeyId::try_from_wire)
            .transpose()
            .map_err(|_| ApiError::InvalidRequest)?;
        Ok((after, self.limit))
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct NamePageResponse {
    items: Vec<NameDto>,
    next_after: Option<String>,
}

impl From<Page<EntityName>> for NamePageResponse {
    fn from(page: Page<EntityName>) -> Self {
        let (items, next_after) = page.into_parts();
        Self {
            items: items.into_iter().map(NameDto::from).collect(),
            next_after: next_after.map(|name| name.as_str().to_owned()),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct CreateApiKeyRequest {
    pub(super) application: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ApiKeyInfoDto {
    key_id: String,
    namespace: String,
    application: String,
    created_at_unix_ms: i64,
    revoked_at_unix_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    expires_at_unix_ms: Option<i64>,
}

impl TryFrom<ApiKeyInfo> for ApiKeyInfoDto {
    type Error = ApiError;

    fn try_from(info: ApiKeyInfo) -> Result<Self, Self::Error> {
        Ok(Self {
            key_id: info.id.to_wire_string(),
            namespace: info.namespace.as_str().into(),
            application: info.application.as_str().into(),
            created_at_unix_ms: unix_millis(info.created_at)?,
            revoked_at_unix_ms: info.revoked_at.map(unix_millis).transpose()?,
            expires_at_unix_ms: info.expires_at.map(unix_millis).transpose()?,
        })
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct IssuedApiKeyDto {
    #[serde(flatten)]
    info: ApiKeyInfoDto,
    api_key: String,
}

impl TryFrom<IssuedApiKey> for IssuedApiKeyDto {
    type Error = ApiError;

    fn try_from(issued: IssuedApiKey) -> Result<Self, Self::Error> {
        Ok(Self {
            info: issued.info.try_into()?,
            api_key: issued.credential.to_wire_string(),
        })
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct ApiKeyPageResponse {
    items: Vec<ApiKeyInfoDto>,
    next_after: Option<String>,
}

impl TryFrom<Page<ApiKeyInfo, ApiKeyId>> for ApiKeyPageResponse {
    type Error = ApiError;

    fn try_from(page: Page<ApiKeyInfo, ApiKeyId>) -> Result<Self, Self::Error> {
        let (items, next_after) = page.into_parts();
        Ok(Self {
            items: items
                .into_iter()
                .map(ApiKeyInfoDto::try_from)
                .collect::<Result<_, _>>()?,
            next_after: next_after.map(ApiKeyId::to_wire_string),
        })
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SubscriptionDto {
    pub(super) name: String,
    pub(super) filters: Vec<String>,
}

impl From<&SubscriptionDefinition> for SubscriptionDto {
    fn from(subscription: &SubscriptionDefinition) -> Self {
        Self {
            name: subscription.key().subscription().as_str().into(),
            filters: subscription
                .patterns()
                .iter()
                .map(ToString::to_string)
                .collect(),
        }
    }
}

#[derive(Serialize)]
pub(super) struct SubscriptionsResponse {
    pub(super) subscriptions: Vec<SubscriptionDto>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct ReceiveRequest {
    target: DeliveryTargetDto,
    #[serde(default = "default_receive_limit")]
    limit: usize,
    #[serde(default)]
    wait_ms: u64,
}

fn default_receive_limit() -> usize {
    1
}

impl ReceiveRequest {
    pub(super) fn into_parameters(self) -> Result<(DeliveryTarget, usize, Duration), ApiError> {
        validate_consumer_limit(self.limit)?;
        if self.wait_ms > MAX_WAIT_MS {
            return Err(ApiError::InvalidRequest);
        }
        Ok((
            self.target.try_into()?,
            self.limit,
            Duration::from_millis(self.wait_ms),
        ))
    }
}

#[derive(Serialize)]
pub(super) struct ReceiveResponse {
    pub(super) deliveries: Vec<LeasedDeliveryDto>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct SettlementRequest {
    lease_token: String,
}

impl SettlementRequest {
    pub(super) fn into_settlement(
        self,
        namespace: EntityName,
        id: &str,
    ) -> Result<LeaseSettlement, ApiError> {
        let id = id
            .parse::<u64>()
            .ok()
            .filter(|_| id.bytes().all(|byte| byte.is_ascii_digit()))
            .and_then(|id| DeliveryId::try_from(id).ok())
            .ok_or(ApiError::InvalidRequest)?;
        let token = LeaseToken::try_from_wire(&self.lease_token)
            .map_err(|_| ApiError::InvalidLeaseToken)?;
        Ok(LeaseSettlement::new(namespace, id, token))
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct CompleteBatchRequest {
    settlements: Vec<BatchSettlementDto>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct BatchSettlementDto {
    delivery_id: String,
    lease_token: String,
}

impl CompleteBatchRequest {
    pub(super) fn into_settlements(
        self,
        namespace: &EntityName,
    ) -> Result<Vec<LeaseSettlement>, ApiError> {
        if !(1..=HTTP_BATCH_SIZE).contains(&self.settlements.len()) {
            return Err(ApiError::InvalidRequest);
        }
        self.settlements
            .into_iter()
            .map(|entry| {
                SettlementRequest {
                    lease_token: entry.lease_token,
                }
                .into_settlement(namespace.clone(), &entry.delivery_id)
            })
            .collect()
    }
}

#[derive(Serialize)]
pub(super) struct CompleteBatchResponse {
    pub(super) results: Vec<CompleteResultDto>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct CompleteResultDto {
    delivery_id: String,
    status: &'static str,
}

impl From<CompleteResult> for CompleteResultDto {
    fn from(result: CompleteResult) -> Self {
        Self {
            delivery_id: result.delivery_id.as_u64().to_string(),
            status: match result.status {
                CompleteStatus::Completed => "completed",
                CompleteStatus::LeaseLost => "lease_lost",
            },
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct DeadLetterRequest {
    target: DeliveryTargetDto,
    #[serde(default = "default_dead_letter_limit")]
    limit: usize,
}

fn default_dead_letter_limit() -> usize {
    10
}

impl DeadLetterRequest {
    pub(super) fn into_parameters(self) -> Result<(DeliveryTarget, usize), ApiError> {
        validate_consumer_limit(self.limit)?;
        Ok((self.target.try_into()?, self.limit))
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct DeadLetterResponse {
    pub(super) dead_letters: Vec<DeadLetterDto>,
}

fn validate_consumer_limit(limit: usize) -> Result<(), ApiError> {
    if !(1..=HTTP_BATCH_SIZE).contains(&limit) {
        return Err(ApiError::InvalidRequest);
    }
    Ok(())
}

fn unix_millis(time: SystemTime) -> Result<i64, ApiError> {
    let elapsed = time
        .duration_since(UNIX_EPOCH)
        .map_err(|_| ApiError::Internal)?;
    i64::try_from(elapsed.as_millis()).map_err(|_| ApiError::Internal)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct PruneRequest {
    completed_before_unix_ms: i64,
    after_message_id: String,
    scan_limit: usize,
    pub(super) dry_run: bool,
    preview_token: Option<String>,
}

impl TryFrom<PruneRequest> for crate::broker::store::retention::PruneOptions {
    type Error = ApiError;

    fn try_from(request: PruneRequest) -> Result<Self, ApiError> {
        let cursor = &request.after_message_id;
        if !cursor.bytes().all(|byte| byte.is_ascii_digit())
            || (cursor.len() > 1 && cursor.starts_with('0'))
        {
            return Err(ApiError::InvalidRequest);
        }
        Ok(Self {
            completed_before_unix_ms: request.completed_before_unix_ms,
            after_message_id: cursor.parse().map_err(|_| ApiError::InvalidRequest)?,
            scan_limit: request.scan_limit,
            dry_run: request.dry_run,
            preview_token: request.preview_token,
        })
    }
}
