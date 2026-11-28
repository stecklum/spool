use axum::{
    Json,
    extract::rejection::JsonRejection,
    http::{HeaderValue, StatusCode, header::WWW_AUTHENTICATE},
    response::{IntoResponse, Response},
};
use serde::Serialize;

use crate::broker::{message::MessageError, resource::ResourceError, store::StoreError};

#[derive(Debug)]
pub(super) struct ApiError {
    status: StatusCode,
    pub(super) code: &'static str,
    message: &'static str,
    invalid_access_token: bool,
}

#[derive(Serialize)]
struct ErrorResponse {
    code: &'static str,
    message: &'static str,
}

impl ApiError {
    pub(super) const fn new(status: StatusCode, code: &'static str, message: &'static str) -> Self {
        Self {
            status,
            code,
            message,
            invalid_access_token: false,
        }
    }

    pub(super) fn invalid_request() -> Self {
        Self::new(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "The request contains invalid data.",
        )
    }

    pub(super) fn payload_too_large() -> Self {
        Self::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            "payload_too_large",
            "The request body or message payload is too large.",
        )
    }

    pub(super) fn internal() -> Self {
        Self::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "internal_error",
            "An internal broker error occurred.",
        )
    }

    pub(super) fn unauthorized() -> Self {
        Self::new(
            StatusCode::UNAUTHORIZED,
            "unauthorized",
            "A valid Bearer token is required.",
        )
    }

    pub(super) fn invalid_access_token() -> Self {
        Self {
            invalid_access_token: true,
            ..Self::unauthorized()
        }
    }

    pub(super) fn identity_provider_unavailable() -> Self {
        Self::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "identity_provider_unavailable",
            "The identity provider is unavailable.",
        )
    }

    pub(super) fn forbidden() -> Self {
        Self::new(
            StatusCode::FORBIDDEN,
            "forbidden",
            "The authenticated principal cannot perform this operation.",
        )
    }

    pub(super) fn authentication_capacity_exhausted() -> Self {
        Self::new(
            StatusCode::TOO_MANY_REQUESTS,
            "authentication_capacity_exhausted",
            "All authentication request slots are in use.",
        )
    }

    pub(super) fn shutting_down() -> Self {
        Self::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "broker_shutting_down",
            "The broker is shutting down.",
        )
    }

    pub(super) fn capacity_exhausted() -> Self {
        Self::new(
            StatusCode::TOO_MANY_REQUESTS,
            "consumer_capacity_exhausted",
            "All consumer request slots are in use.",
        )
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let mut response = (
            self.status,
            Json(ErrorResponse {
                code: self.code,
                message: self.message,
            }),
        )
            .into_response();
        if self.status == StatusCode::UNAUTHORIZED {
            let challenge = if self.invalid_access_token {
                "Bearer error=\"invalid_token\""
            } else {
                "Bearer"
            };
            response
                .headers_mut()
                .insert(WWW_AUTHENTICATE, HeaderValue::from_static(challenge));
        }
        response
    }
}

impl From<JsonRejection> for ApiError {
    fn from(error: JsonRejection) -> Self {
        match error.status() {
            StatusCode::PAYLOAD_TOO_LARGE => Self::payload_too_large(),
            StatusCode::UNSUPPORTED_MEDIA_TYPE => Self::new(
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "unsupported_media_type",
                "The request must contain JSON.",
            ),
            _ => Self::invalid_request(),
        }
    }
}

impl From<MessageError> for ApiError {
    fn from(error: MessageError) -> Self {
        match error {
            MessageError::PayloadTooLarge { .. } => Self::payload_too_large(),
            _ => Self::invalid_request(),
        }
    }
}

impl From<ResourceError> for ApiError {
    fn from(_: ResourceError) -> Self {
        Self::invalid_request()
    }
}

impl From<StoreError> for ApiError {
    fn from(error: StoreError) -> Self {
        match error {
            StoreError::NamespaceNotFound => Self::new(
                StatusCode::NOT_FOUND,
                "namespace_not_found",
                "The namespace does not exist.",
            ),
            StoreError::NamespaceAlreadyExists => Self::new(
                StatusCode::CONFLICT,
                "namespace_already_exists",
                "The namespace already exists.",
            ),
            StoreError::ApiKeyNotFound => Self::new(
                StatusCode::NOT_FOUND,
                "api_key_not_found",
                "The API key does not exist in this namespace.",
            ),
            StoreError::TargetNotFound => Self::new(
                StatusCode::NOT_FOUND,
                "target_not_found",
                "The delivery target does not exist.",
            ),
            StoreError::TopicNotFound => Self::new(
                StatusCode::NOT_FOUND,
                "topic_not_found",
                "The topic does not exist.",
            ),
            StoreError::ResourceAlreadyExists => Self::new(
                StatusCode::CONFLICT,
                "resource_already_exists",
                "The resource already exists.",
            ),
            StoreError::DeduplicationConflict => Self::new(
                StatusCode::CONFLICT,
                "deduplication_conflict",
                "The deduplication key already identifies a different message.",
            ),
            StoreError::NoMatchingSubscriptions => Self::new(
                StatusCode::CONFLICT,
                "no_matching_subscriptions",
                "No subscription matches the message subject.",
            ),
            StoreError::LeaseLost => Self::new(
                StatusCode::CONFLICT,
                "lease_lost",
                "The delivery lease is no longer valid.",
            ),
            StoreError::InvalidReceiveLimit
            | StoreError::InvalidReceiveWait
            | StoreError::InvalidDeadLetterLimit
            | StoreError::InvalidPageLimit => Self::invalid_request(),
            StoreError::WorkerStopped | StoreError::WorkerPanicked => Self::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "broker_unavailable",
                "The broker storage worker is unavailable.",
            ),
            _ => Self::internal(),
        }
    }
}
