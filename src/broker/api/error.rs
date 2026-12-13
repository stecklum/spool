use axum::{
    Json,
    extract::rejection::JsonRejection,
    http::{
        HeaderValue, StatusCode,
        header::{RETRY_AFTER, WWW_AUTHENTICATE},
    },
    response::{IntoResponse, Response},
};
use serde::Serialize;

use crate::broker::{
    access::authentication::AuthenticationError,
    message::MessageError,
    resource::ResourceError,
    security::{authorization::AuthorizationError, rate_limit::RateLimitError},
    store::StoreError,
};

#[derive(Debug)]
pub(in crate::broker) enum ApiError {
    AccessChanged,
    AmqpInstanceMismatch,
    ApiKeyNotFound,
    AuthenticationCapacityExhausted,
    BrokerUnavailable,
    ConsumerCapacityExhausted,
    DeduplicationConflict,
    HistoryNotFound,
    RetryConflict,
    RetentionConflict,
    RetentionPreviewConflict,
    Forbidden,
    IdentityProviderUnavailable,
    Internal,
    InvalidAccessToken,
    InvalidLeaseToken,
    InvalidPayloadEncoding,
    InvalidRequest,
    InvalidSchedule,
    LeaseLost,
    NamespaceAlreadyExists,
    NamespaceNotFound,
    NoMatchingSubscriptions,
    PayloadTooLarge,
    RateLimited,
    RequestBodyTimeout,
    RequestCapacityExhausted,
    ResourceAlreadyExists,
    ShuttingDown,
    TargetNotFound,
    TopicNotFound,
    Unauthorized,
    UnsupportedMediaType,
}

#[derive(Serialize)]
struct ErrorResponse {
    code: &'static str,
    message: &'static str,
}

impl ApiError {
    const fn definition(&self) -> (StatusCode, &'static str, &'static str) {
        match self {
            Self::AmqpInstanceMismatch => (
                StatusCode::CONFLICT,
                "amqp_instance_mismatch",
                "The HTTP request was routed to a different AMQP broker instance.",
            ),
            Self::AccessChanged => (
                StatusCode::SERVICE_UNAVAILABLE,
                "access_changed",
                "The broker access policy changed during the request. Retry with the current policy.",
            ),
            Self::ApiKeyNotFound => (
                StatusCode::NOT_FOUND,
                "api_key_not_found",
                "The API key does not exist in this namespace.",
            ),
            Self::AuthenticationCapacityExhausted => (
                StatusCode::TOO_MANY_REQUESTS,
                "authentication_capacity_exhausted",
                "All authentication request slots are in use.",
            ),
            Self::BrokerUnavailable => (
                StatusCode::SERVICE_UNAVAILABLE,
                "broker_unavailable",
                "The broker storage worker is unavailable.",
            ),
            Self::ConsumerCapacityExhausted => (
                StatusCode::TOO_MANY_REQUESTS,
                "consumer_capacity_exhausted",
                "All consumer request slots are in use.",
            ),
            Self::RetentionPreviewConflict => (
                StatusCode::CONFLICT,
                "retention_preview_conflict",
                "The deletion set changed. Run a new preview.",
            ),
            Self::HistoryNotFound => (
                StatusCode::NOT_FOUND,
                "history_not_found",
                "The message or delivery does not exist in this namespace.",
            ),
            Self::RetryConflict => (
                StatusCode::CONFLICT,
                "retry_revision_conflict",
                "The retry policy changed. Read the current revision and retry.",
            ),
            Self::RetentionConflict => (
                StatusCode::CONFLICT,
                "retention_revision_conflict",
                "The retention policy changed. Read the current revision and retry.",
            ),
            Self::DeduplicationConflict => (
                StatusCode::CONFLICT,
                "deduplication_conflict",
                "The deduplication key already identifies a different message.",
            ),
            Self::Forbidden => (
                StatusCode::FORBIDDEN,
                "forbidden",
                "The authenticated principal cannot perform this operation.",
            ),
            Self::IdentityProviderUnavailable => (
                StatusCode::SERVICE_UNAVAILABLE,
                "identity_provider_unavailable",
                "The identity provider is unavailable.",
            ),
            Self::Internal => (
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal_error",
                "An internal broker error occurred.",
            ),
            Self::InvalidLeaseToken => (
                StatusCode::BAD_REQUEST,
                "invalid_lease_token",
                "The lease token must be a canonical UUIDv4.",
            ),
            Self::InvalidPayloadEncoding => (
                StatusCode::BAD_REQUEST,
                "invalid_payload_encoding",
                "The payload must be standard Base64 with padding.",
            ),
            Self::InvalidSchedule => (
                StatusCode::BAD_REQUEST,
                "invalid_schedule",
                "Schedule a new message for a time in the next 30 days.",
            ),
            Self::InvalidRequest => (
                StatusCode::BAD_REQUEST,
                "invalid_request",
                "The request contains invalid data.",
            ),
            Self::LeaseLost => (
                StatusCode::CONFLICT,
                "lease_lost",
                "The delivery lease is no longer valid.",
            ),
            Self::NamespaceAlreadyExists => (
                StatusCode::CONFLICT,
                "namespace_already_exists",
                "The namespace already exists.",
            ),
            Self::NamespaceNotFound => (
                StatusCode::NOT_FOUND,
                "namespace_not_found",
                "The namespace does not exist.",
            ),
            Self::NoMatchingSubscriptions => (
                StatusCode::CONFLICT,
                "no_matching_subscriptions",
                "No subscription matches the message subject.",
            ),
            Self::PayloadTooLarge => (
                StatusCode::PAYLOAD_TOO_LARGE,
                "payload_too_large",
                "The request body or message payload is too large.",
            ),
            Self::RateLimited => (
                StatusCode::TOO_MANY_REQUESTS,
                "rate_limited",
                "The request rate limit was reached.",
            ),
            Self::RequestBodyTimeout => (
                StatusCode::REQUEST_TIMEOUT,
                "request_body_timeout",
                "The request body did not arrive in time.",
            ),
            Self::RequestCapacityExhausted => (
                StatusCode::TOO_MANY_REQUESTS,
                "request_capacity_exhausted",
                "All request slots are in use.",
            ),
            Self::ResourceAlreadyExists => (
                StatusCode::CONFLICT,
                "resource_already_exists",
                "The resource already exists.",
            ),
            Self::ShuttingDown => (
                StatusCode::SERVICE_UNAVAILABLE,
                "broker_shutting_down",
                "The broker is shutting down.",
            ),
            Self::TargetNotFound => (
                StatusCode::NOT_FOUND,
                "target_not_found",
                "The delivery target does not exist.",
            ),
            Self::TopicNotFound => (
                StatusCode::NOT_FOUND,
                "topic_not_found",
                "The topic does not exist.",
            ),
            Self::Unauthorized | Self::InvalidAccessToken => (
                StatusCode::UNAUTHORIZED,
                "unauthorized",
                "A valid Bearer token is required.",
            ),
            Self::UnsupportedMediaType => (
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "unsupported_media_type",
                "The request must contain JSON.",
            ),
        }
    }

    #[cfg(test)]
    pub(super) const fn code(&self) -> &'static str {
        self.definition().1
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let (status, code, message) = self.definition();
        let mut response = (status, Json(ErrorResponse { code, message })).into_response();
        let challenge = match self {
            Self::Unauthorized => Some("Bearer"),
            Self::InvalidAccessToken => Some("Bearer error=\"invalid_token\""),
            _ => None,
        };
        if let Some(challenge) = challenge {
            response
                .headers_mut()
                .insert(WWW_AUTHENTICATE, HeaderValue::from_static(challenge));
        }
        if matches!(self, Self::RateLimited) {
            response
                .headers_mut()
                .insert(RETRY_AFTER, HeaderValue::from_static("1"));
        }
        response
    }
}

impl From<JsonRejection> for ApiError {
    fn from(error: JsonRejection) -> Self {
        match error.status() {
            StatusCode::PAYLOAD_TOO_LARGE => Self::PayloadTooLarge,
            StatusCode::UNSUPPORTED_MEDIA_TYPE => Self::UnsupportedMediaType,
            _ => Self::InvalidRequest,
        }
    }
}

impl From<MessageError> for ApiError {
    fn from(error: MessageError) -> Self {
        match error {
            MessageError::PayloadTooLarge { .. } => Self::PayloadTooLarge,
            _ => Self::InvalidRequest,
        }
    }
}

impl From<ResourceError> for ApiError {
    fn from(_: ResourceError) -> Self {
        Self::InvalidRequest
    }
}

impl From<AuthorizationError> for ApiError {
    fn from(_: AuthorizationError) -> Self {
        Self::Forbidden
    }
}

impl From<RateLimitError> for ApiError {
    fn from(error: RateLimitError) -> Self {
        match error {
            RateLimitError::Exhausted => Self::RateLimited,
            RateLimitError::Unavailable => {
                tracing::error!(
                    category = "rate_limiter_unavailable",
                    "Broker request failed"
                );
                Self::Internal
            }
        }
    }
}

impl From<AuthenticationError> for ApiError {
    fn from(error: AuthenticationError) -> Self {
        match error {
            AuthenticationError::Unauthorized => Self::Unauthorized,
            AuthenticationError::Forbidden => Self::Forbidden,
            AuthenticationError::InvalidAccessToken => Self::InvalidAccessToken,
            AuthenticationError::IdentityProviderUnavailable => Self::IdentityProviderUnavailable,
            AuthenticationError::Storage(error) => error.into(),
        }
    }
}

impl From<StoreError> for ApiError {
    fn from(error: StoreError) -> Self {
        match error {
            StoreError::NamespaceNotFound => Self::NamespaceNotFound,
            StoreError::NamespaceAlreadyExists => Self::NamespaceAlreadyExists,
            StoreError::ApiKeyNotFound => Self::ApiKeyNotFound,
            StoreError::TargetNotFound => Self::TargetNotFound,
            StoreError::TopicNotFound => Self::TopicNotFound,
            StoreError::ResourceAlreadyExists => Self::ResourceAlreadyExists,
            StoreError::DeduplicationConflict => Self::DeduplicationConflict,
            StoreError::InvalidSchedule => Self::InvalidSchedule,
            StoreError::NoMatchingSubscriptions => Self::NoMatchingSubscriptions,
            StoreError::Forbidden => Self::Forbidden,
            StoreError::AccessChanged => Self::AccessChanged,
            StoreError::CredentialInvalid => Self::Unauthorized,
            StoreError::LeaseLost => Self::LeaseLost,
            StoreError::InvalidReceiveLimit
            | StoreError::InvalidPrune
            | StoreError::InvalidCompleteBatch
            | StoreError::InvalidReceiveWait
            | StoreError::InvalidDeadLetterLimit
            | StoreError::InvalidPageLimit
            | StoreError::InvalidApiKeyLifetime => Self::InvalidRequest,
            StoreError::WorkerStopped | StoreError::WorkerPanicked => Self::BrokerUnavailable,
            _ => Self::Internal,
        }
    }
}

#[cfg(test)]
mod tests;
