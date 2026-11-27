use axum::http::{HeaderMap, header::AUTHORIZATION};
use subtle::ConstantTimeEq;

use crate::config::ApiToken;

pub(crate) fn is_authorized(headers: &HeaderMap, expected: &ApiToken) -> bool {
    bearer_token(headers).is_some_and(|token| matches_api_token(token, expected))
}

pub(crate) fn bearer_token(headers: &HeaderMap) -> Option<&str> {
    let mut values = headers.get_all(AUTHORIZATION).iter();
    let (scheme, token) = values
        .next()
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split_once(' '))?;
    let token = token.trim_start_matches(' ');
    (values.next().is_none() && scheme.eq_ignore_ascii_case("Bearer") && !token.is_empty())
        .then_some(token)
}

pub(crate) fn matches_api_token(token: &str, expected: &ApiToken) -> bool {
    bool::from(token.as_bytes().ct_eq(expected.as_bytes()))
}
