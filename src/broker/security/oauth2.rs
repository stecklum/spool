use std::{
    collections::HashMap,
    fmt,
    time::{Duration, SystemTime},
};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use jsonwebtoken::{Algorithm, DecodingKey, Validation, decode};
use reqwest::Url;
use serde::{Deserialize, Deserializer};

mod config;
mod jwks;
pub(in crate::broker) use jwks::JwksProvider;

use super::OAuth2Identity;
use config::LocalIdentity;
pub(crate) use config::OAuth2Config;

#[cfg(test)]
pub(crate) mod tests;

const MAX_TOKEN_BYTES: usize = 16 * 1024;
const MAX_TOKEN_LIFETIME: u64 = 3_600;

pub(in crate::broker) fn safe_https(url: &Url) -> bool {
    url.scheme() == "https"
        && url.host_str().is_some()
        && url.username().is_empty()
        && url.password().is_none()
        && url.fragment().is_none()
}

pub(in crate::broker) fn parse_https_endpoint(value: &str) -> Option<Url> {
    let (_, suffix) = value.split_once("://")?;
    let authority = suffix.split(['/', '?', '#']).next()?;
    if authority.is_empty()
        || authority.contains('@')
        || value.contains('\\')
        || value.chars().any(|c| c.is_whitespace() || c.is_control())
    {
        return None;
    }
    let url = Url::parse(value).ok()?;
    safe_https(&url).then_some(url)
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum OAuth2Error {
    InvalidToken,
    UnmappedIdentity,
    KeysUnavailable,
}

impl fmt::Display for OAuth2Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidToken => f.write_str("invalid OAuth2 access token"),
            Self::UnmappedIdentity => f.write_str("OAuth2 identity has no local binding"),
            Self::KeysUnavailable => f.write_str("OAuth2 signing keys are unavailable"),
        }
    }
}

impl std::error::Error for OAuth2Error {}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct VerifiedAccessToken {
    pub(crate) issuer: String,
    pub(crate) subject: String,
    pub(crate) client_id: String,
    pub(crate) key_id: String,
    pub(crate) expires_at_unix_secs: u64,
}

pub(crate) struct AccessTokenVerifier {
    issuer: String,
    audience: String,
    max_token_lifetime: u64,
    jwks: JwksProvider,
}

impl AccessTokenVerifier {
    pub(crate) fn new(
        issuer: String,
        audience: String,
        jwks_url: Url,
        max_token_ttl: Duration,
    ) -> Result<Self, OAuth2Error> {
        Ok(Self {
            issuer,
            audience,
            max_token_lifetime: max_token_ttl.as_secs(),
            jwks: JwksProvider::new(jwks_url)?,
        })
    }

    pub(crate) async fn authenticate(
        &self,
        wire: &str,
    ) -> Result<VerifiedAccessToken, OAuth2Error> {
        let token = AccessToken::parse(wire)?;
        let key = self.jwks.key_for(&token.kid).await?;
        let claims = token.verify(&key, &self.issuer, &self.audience)?;
        // The shared validation has already checked that exp is greater than iat.
        if !claims.aud.is_exact(&self.audience)
            || claims.exp - claims.iat > self.max_token_lifetime
            || claims.has_confirmation
        {
            return Err(OAuth2Error::InvalidToken);
        }
        Ok(VerifiedAccessToken {
            issuer: claims.iss,
            subject: claims.sub,
            client_id: claims.client_id,
            key_id: token.kid,
            expires_at_unix_secs: claims.exp,
        })
    }
}

pub(crate) struct OAuth2Verifier {
    issuer: String,
    audience: String,
    bindings: HashMap<(String, String), LocalIdentity>,
    jwks: JwksProvider,
}

impl OAuth2Verifier {
    pub(crate) async fn load(config: OAuth2Config) -> Result<Self, OAuth2Error> {
        Ok(Self {
            issuer: config.issuer,
            audience: config.audience,
            bindings: config.bindings,
            jwks: JwksProvider::load(config.jwks_url).await?,
        })
    }

    pub(crate) async fn authenticate(&self, wire: &str) -> Result<OAuth2Identity, OAuth2Error> {
        let token = AccessToken::parse(wire)?;
        let key = self.jwks.key_for(&token.kid).await?;
        let claims = token.verify(&key, &self.issuer, &self.audience)?;
        let external = (claims.sub, claims.client_id);
        let local = self
            .bindings
            .get(&external)
            .ok_or(OAuth2Error::UnmappedIdentity)?;
        Ok(OAuth2Identity {
            issuer: claims.iss,
            subject: external.0,
            client_id: external.1,
            namespace: local.namespace.clone(),
            application: local.application.clone(),
        })
    }

    #[cfg(test)]
    pub(crate) async fn age_keys_for_test(&self, age: std::time::Duration) {
        self.jwks.age_for_test(age).await;
    }
}

struct AccessToken<'a> {
    wire: &'a str,
    kid: String,
}

impl<'a> AccessToken<'a> {
    fn parse(wire: &'a str) -> Result<Self, OAuth2Error> {
        if wire.len() > MAX_TOKEN_BYTES || !wire.is_ascii() {
            return Err(OAuth2Error::InvalidToken);
        }
        let mut parts = wire.split('.');
        let (Some(header), Some(payload), Some(signature), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err(OAuth2Error::InvalidToken);
        };
        if ![header, payload, signature].into_iter().all(valid_segment) {
            return Err(OAuth2Error::InvalidToken);
        }
        let header = URL_SAFE_NO_PAD
            .decode(header)
            .map_err(|_| OAuth2Error::InvalidToken)?;
        let header: AccessTokenHeader =
            serde_json::from_slice(&header).map_err(|_| OAuth2Error::InvalidToken)?;
        if header.alg != "RS256"
            || !(header.typ.eq_ignore_ascii_case("at+jwt")
                || header.typ.eq_ignore_ascii_case("application/at+jwt"))
            || !valid_key_id(&header.kid)
        {
            return Err(OAuth2Error::InvalidToken);
        }
        Ok(Self {
            wire,
            kid: header.kid,
        })
    }

    fn verify(
        &self,
        key: &DecodingKey,
        issuer: &str,
        audience: &str,
    ) -> Result<AccessTokenClaims, OAuth2Error> {
        let mut validation = Validation::new(Algorithm::RS256);
        validation.set_issuer(&[issuer]);
        validation.set_audience(&[audience]);
        validation.set_required_spec_claims(&["iss", "aud", "sub", "exp"]);
        validation.validate_exp = true;
        validation.validate_nbf = true;
        validation.validate_aud = true;
        validation.leeway = 0;

        let claims = decode::<AccessTokenClaims>(self.wire, key, &validation)
            .map_err(|_| OAuth2Error::InvalidToken)?
            .claims;
        if !claims.aud.contains(audience) {
            return Err(OAuth2Error::InvalidToken);
        }
        let now = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .map_err(|_| OAuth2Error::InvalidToken)?
            .as_secs();
        validate_claims(&claims, now)?;
        Ok(claims)
    }
}

fn valid_segment(segment: &str) -> bool {
    !segment.is_empty()
        && segment.len() % 4 != 1
        && segment
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
}

fn valid_key_id(id: &str) -> bool {
    (1..=128).contains(&id.len()) && id.bytes().all(|byte| byte.is_ascii_graphic())
}

fn valid_external_id(value: &str) -> bool {
    (1..=256).contains(&value.len()) && !value.chars().any(char::is_control)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AccessTokenHeader {
    alg: String,
    typ: String,
    kid: String,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum AudienceClaim {
    Single(String),
    Multiple(Vec<String>),
}

impl AudienceClaim {
    fn contains(&self, expected: &str) -> bool {
        match self {
            Self::Single(value) => value == expected,
            Self::Multiple(values) => values.iter().any(|value| value == expected),
        }
    }

    fn is_exact(&self, expected: &str) -> bool {
        match self {
            Self::Single(value) => value == expected,
            Self::Multiple(values) => matches!(values.as_slice(), [value] if value == expected),
        }
    }
}

#[derive(Deserialize)]
struct AccessTokenClaims {
    iss: String,
    sub: String,
    aud: AudienceClaim,
    client_id: String,
    exp: u64,
    iat: u64,
    jti: String,
    #[serde(default, deserialize_with = "present_timestamp")]
    nbf: Option<u64>,
    #[serde(rename = "cnf", default, deserialize_with = "present_confirmation")]
    has_confirmation: bool,
}

fn present_timestamp<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<u64>, D::Error> {
    u64::deserialize(deserializer).map(Some)
}

fn present_confirmation<'de, D: Deserializer<'de>>(deserializer: D) -> Result<bool, D::Error> {
    serde::de::IgnoredAny::deserialize(deserializer).map(|_| true)
}

fn validate_claims(claims: &AccessTokenClaims, now: u64) -> Result<(), OAuth2Error> {
    let lifetime = claims
        .exp
        .checked_sub(claims.iat)
        .ok_or(OAuth2Error::InvalidToken)?;
    if !(1..=MAX_TOKEN_LIFETIME).contains(&lifetime)
        || now >= claims.exp
        || now < claims.iat
        || claims.nbf.is_some_and(|nbf| now < nbf || nbf >= claims.exp)
        || ![&claims.sub, &claims.client_id, &claims.jti]
            .into_iter()
            .all(|value| valid_external_id(value))
    {
        return Err(OAuth2Error::InvalidToken);
    }
    Ok(())
}
