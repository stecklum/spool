use std::collections::BTreeSet;

use axum::{body::to_bytes, http::header::CONTENT_TYPE};
use serde::Deserialize;

use super::*;

#[derive(Debug, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "camelCase")]
struct BrokerErrorResponse {
    status: u16,
    body: ErrorBody,
    retry_after: Option<u32>,
    www_authenticate: Option<String>,
}

#[derive(Debug, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
struct ErrorBody {
    code: String,
    message: String,
}

#[tokio::test]
async fn broker_http_error_responses_match_shared_contract() {
    let fixture: Vec<BrokerErrorResponse> = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/broker_v1_errors.json"
    ))
    .unwrap();
    let expected_count = fixture.len();
    let expected = fixture.into_iter().collect::<BTreeSet<_>>();
    assert_eq!(expected.len(), expected_count, "duplicate error fixture");

    let errors = [
        ApiError::from(StoreError::AccessChanged),
        ApiError::ApiKeyNotFound,
        ApiError::AuthenticationCapacityExhausted,
        ApiError::BrokerUnavailable,
        ApiError::ConsumerCapacityExhausted,
        ApiError::DeduplicationConflict,
        ApiError::Forbidden,
        ApiError::IdentityProviderUnavailable,
        ApiError::Internal,
        ApiError::InvalidAccessToken,
        ApiError::InvalidLeaseToken,
        ApiError::InvalidPayloadEncoding,
        ApiError::InvalidRequest,
        ApiError::from(StoreError::InvalidSchedule),
        ApiError::LeaseLost,
        ApiError::NamespaceAlreadyExists,
        ApiError::NamespaceNotFound,
        ApiError::NoMatchingSubscriptions,
        ApiError::PayloadTooLarge,
        ApiError::RateLimited,
        ApiError::RequestBodyTimeout,
        ApiError::RequestCapacityExhausted,
        ApiError::ResourceAlreadyExists,
        ApiError::ShuttingDown,
        ApiError::TargetNotFound,
        ApiError::TopicNotFound,
        ApiError::Unauthorized,
        ApiError::UnsupportedMediaType,
    ];
    let mut actual = BTreeSet::new();
    for error in errors {
        let (parts, body) = error.into_response().into_parts();
        let body = to_bytes(body, 1024).await.unwrap();
        assert_eq!(parts.headers[CONTENT_TYPE], "application/json");
        assert!(
            actual.insert(BrokerErrorResponse {
                status: parts.status.as_u16(),
                body: serde_json::from_slice(&body).unwrap(),
                retry_after: parts.headers.get(RETRY_AFTER).map(|value| value
                    .to_str()
                    .unwrap()
                    .parse()
                    .unwrap()),
                www_authenticate: parts
                    .headers
                    .get(WWW_AUTHENTICATE)
                    .map(|value| value.to_str().unwrap().to_owned()),
            })
        );
    }
    assert_eq!(actual, expected);
}
