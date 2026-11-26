use axum::http::{HeaderMap, header::AUTHORIZATION};
use subtle::ConstantTimeEq;

use crate::config::ApiToken;

pub(crate) fn is_authorized(headers: &HeaderMap, expected: &ApiToken) -> bool {
    let mut values = headers.get_all(AUTHORIZATION).iter();
    let Some((scheme, token)) = values
        .next()
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split_once(' '))
    else {
        return false;
    };
    let token = token.trim_start_matches(' ');
    values.next().is_none()
        && scheme.eq_ignore_ascii_case("Bearer")
        && !token.is_empty()
        && bool::from(token.as_bytes().ct_eq(expected.as_bytes()))
}
