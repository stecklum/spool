use crate::broker::configuration;
use crate::broker::store::{StoreError, inspect};
use crate::broker::telemetry::TelemetryError;
use axum::Json;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde_json::json;

#[derive(Debug)]
pub(super) enum AdminError {
    Unauthorized,
    Forbidden,
    Reauthenticate,
    InvalidOrigin,
    InvalidCsrf,
    Missing,
    Busy,
    Unavailable,
    Invalid(&'static str),
    Conflict(&'static str),
}

impl std::fmt::Display for AdminError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.details().2)
    }
}

impl std::error::Error for AdminError {}

impl AdminError {
    fn details(&self) -> (StatusCode, &'static str, &'static str) {
        use StatusCode as S;
        match self {
            Self::Unauthorized => (S::UNAUTHORIZED, "unauthorized", "Sign in to SPOOL."),
            Self::Forbidden => (
                S::FORBIDDEN,
                "forbidden",
                "This action requires additional permissions.",
            ),
            Self::Reauthenticate => (
                S::FORBIDDEN,
                "reauthentication_required",
                "Sign in again before making this change.",
            ),
            Self::InvalidOrigin => (
                S::FORBIDDEN,
                "invalid_origin",
                "Open the console on its configured address before making changes.",
            ),
            Self::InvalidCsrf => (
                S::FORBIDDEN,
                "invalid_csrf",
                "This request could not verify your session. Reload the page and try again.",
            ),
            Self::Missing => (
                S::NOT_FOUND,
                "not_found",
                "The requested resource no longer exists.",
            ),
            Self::Busy => (
                S::TOO_MANY_REQUESTS,
                "busy",
                "The console is busy. Try again shortly.",
            ),
            Self::Unavailable => (
                S::SERVICE_UNAVAILABLE,
                "unavailable",
                "The administrative service is temporarily unavailable.",
            ),
            Self::Invalid(message) => (S::BAD_REQUEST, "invalid_request", message),
            Self::Conflict(message) => (S::CONFLICT, "conflict", message),
        }
    }
}

impl IntoResponse for AdminError {
    fn into_response(self) -> Response {
        let (status, code, message) = self.details();
        let mut response = (status, Json(json!({"code":code,"message":message}))).into_response();
        if matches!(self, Self::Busy) {
            response
                .headers_mut()
                .insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
        }
        response
    }
}

impl From<TelemetryError> for AdminError {
    fn from(error: TelemetryError) -> Self {
        match error {
            TelemetryError::Busy => Self::Busy,
            TelemetryError::Unavailable => Self::Unavailable,
            TelemetryError::Invalid(reason) => Self::Invalid(reason),
        }
    }
}

impl From<inspect::ReadError> for AdminError {
    fn from(error: inspect::ReadError) -> Self {
        match error {
            inspect::ReadError::Busy => Self::Busy,
            inspect::ReadError::Unavailable => Self::Unavailable,
        }
    }
}

impl From<configuration::ConfigurationError> for AdminError {
    fn from(error: configuration::ConfigurationError) -> Self {
        use configuration::ConfigurationError;
        match error {
            ConfigurationError::Invalid(reason) => Self::Invalid(reason),
            ConfigurationError::Conflict(reason) => Self::Conflict(reason),
            ConfigurationError::Unavailable => Self::Unavailable,
            ConfigurationError::Store(error) => error.into(),
        }
    }
}

impl From<StoreError> for AdminError {
    fn from(error: StoreError) -> Self {
        match error {
            StoreError::NamespaceNotFound
            | StoreError::TopicNotFound
            | StoreError::TargetNotFound
            | StoreError::ApiKeyNotFound => Self::Missing,
            StoreError::NamespaceAlreadyExists | StoreError::ResourceAlreadyExists => {
                Self::Conflict("The resource already exists.")
            }
            StoreError::AccessChanged | StoreError::CredentialInvalid => Self::Unauthorized,
            StoreError::AdminConflict => {
                Self::Conflict("The resource is in use, or its state changed.")
            }
            StoreError::InvalidPrune => Self::Invalid(
                "Retention requires a cutoff at least seven days old and a valid cursor and page size.",
            ),
            StoreError::Resource(_) | StoreError::Message(_) => {
                Self::Invalid("Invalid resource definition.")
            }
            _ => Self::Unavailable,
        }
    }
}
