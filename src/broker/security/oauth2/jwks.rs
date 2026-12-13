use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Duration,
};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use jsonwebtoken::DecodingKey;
use reqwest::{Client, Method, Request, StatusCode, Url};
use serde::{Deserialize, Deserializer};
use serde_json::{Map, Value};
use tokio::{
    sync::Mutex,
    time::{Instant, timeout},
};

use super::{OAuth2Error, safe_https, valid_key_id};

const MAX_JWKS_BYTES: usize = 128 * 1024;
const MAX_JWKS_KEYS: usize = 32;
pub(super) const CACHE_TTL: Duration = Duration::from_secs(300);
pub(super) const REFRESH_INTERVAL: Duration = Duration::from_secs(10);
const FETCH_TIMEOUT: Duration = Duration::from_secs(3);
const LOOKUP_TIMEOUT: Duration = Duration::from_secs(5);

type Keys = HashMap<String, Arc<DecodingKey>>;

#[derive(Deserialize)]
struct RawJwks {
    keys: Vec<RawJwk>,
}

#[derive(Deserialize)]
struct RawJwk {
    kty: String,
    kid: Option<String>,
    #[serde(default, deserialize_with = "present_member")]
    n: Option<Value>,
    #[serde(default, deserialize_with = "present_member")]
    e: Option<Value>,
    #[serde(default, deserialize_with = "present_member")]
    alg: Option<Value>,
    #[serde(rename = "use", default, deserialize_with = "present_member")]
    purpose: Option<Value>,
    #[serde(default, deserialize_with = "present_member")]
    key_ops: Option<Value>,
    #[serde(flatten)]
    additional_members: Map<String, Value>,
}

fn present_member<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Value>, D::Error> {
    Value::deserialize(deserializer).map(Some)
}

pub(super) fn parse_jwks(body: &[u8]) -> Result<Keys, OAuth2Error> {
    if body.len() > MAX_JWKS_BYTES {
        return Err(OAuth2Error::KeysUnavailable);
    }
    let jwks: RawJwks = serde_json::from_slice(body).map_err(|_| OAuth2Error::KeysUnavailable)?;
    if jwks.keys.len() > MAX_JWKS_KEYS {
        return Err(OAuth2Error::KeysUnavailable);
    }
    let mut ids = HashSet::new();
    let mut keys = HashMap::new();
    for jwk in &jwks.keys {
        if let Some(id) = &jwk.kid
            && !ids.insert(id)
        {
            return Err(OAuth2Error::KeysUnavailable);
        }
        if jwk.kty != "RSA" {
            continue;
        }
        if ["d", "p", "q", "dp", "dq", "qi", "oth"]
            .iter()
            .any(|name| jwk.additional_members.contains_key(*name))
        {
            return Err(OAuth2Error::KeysUnavailable);
        }
        if !compatible_purpose(jwk)? {
            continue;
        }
        let id = jwk
            .kid
            .as_deref()
            .filter(|id| valid_key_id(id))
            .ok_or(OAuth2Error::KeysUnavailable)?;
        let n = jwk
            .n
            .as_ref()
            .and_then(Value::as_str)
            .ok_or(OAuth2Error::KeysUnavailable)?;
        let e = jwk
            .e
            .as_ref()
            .and_then(Value::as_str)
            .ok_or(OAuth2Error::KeysUnavailable)?;
        if e != "AQAB" || !valid_modulus(n) {
            return Err(OAuth2Error::KeysUnavailable);
        }
        let key =
            DecodingKey::from_rsa_components(n, e).map_err(|_| OAuth2Error::KeysUnavailable)?;
        keys.insert(id.to_owned(), Arc::new(key));
    }
    Ok(keys)
}

fn compatible_purpose(jwk: &RawJwk) -> Result<bool, OAuth2Error> {
    for (value, expected) in [(jwk.alg.as_ref(), "RS256"), (jwk.purpose.as_ref(), "sig")] {
        if let Some(value) = value {
            let value = value.as_str().ok_or(OAuth2Error::KeysUnavailable)?;
            if value != expected {
                return Ok(false);
            }
        }
    }
    if let Some(operations) = &jwk.key_ops {
        let operations = operations.as_array().ok_or(OAuth2Error::KeysUnavailable)?;
        if !operations.iter().all(Value::is_string) {
            return Err(OAuth2Error::KeysUnavailable);
        }
        return Ok(
            matches!(operations.as_slice(), [operation] if operation.as_str() == Some("verify")),
        );
    }
    Ok(true)
}

fn valid_modulus(n: &str) -> bool {
    if !(342..=683).contains(&n.len()) {
        return false;
    }
    let Ok(bytes) = URL_SAFE_NO_PAD.decode(n) else {
        return false;
    };
    let Some(&first) = bytes.first() else {
        return false;
    };
    let bit_len = bytes.len() * 8 - first.leading_zeros() as usize;
    first != 0 && (2048..=4096).contains(&bit_len) && bytes.last().is_some_and(|byte| byte % 2 == 1)
}

struct Snapshot {
    keys: Keys,
    loaded_at: Instant,
}

#[derive(Default)]
struct Cache {
    snapshot: Option<Snapshot>,
    last_refresh_attempt: Option<Instant>,
    last_refresh_succeeded: bool,
}

pub(in crate::broker) struct JwksProvider {
    client: Client,
    request: Request,
    cache: Mutex<Cache>,
}

impl JwksProvider {
    pub(super) fn new(endpoint: Url) -> Result<Self, OAuth2Error> {
        let client = match endpoint.scheme() {
            "https" if safe_https(&endpoint) => Client::builder().https_only(true),
            #[cfg(test)]
            "http"
                if endpoint.host_str() == Some("127.0.0.1")
                    && endpoint.username().is_empty()
                    && endpoint.password().is_none()
                    && endpoint.fragment().is_none() =>
            {
                Client::builder()
            }
            _ => return Err(OAuth2Error::KeysUnavailable),
        }
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .no_proxy()
        .timeout(FETCH_TIMEOUT)
        .build()
        .map_err(|_| OAuth2Error::KeysUnavailable)?;
        Ok(Self {
            client,
            request: Request::new(Method::GET, endpoint),
            cache: Mutex::new(Cache::default()),
        })
    }

    pub(in crate::broker) async fn load(endpoint: Url) -> Result<Self, OAuth2Error> {
        let provider = Self::new(endpoint)?;
        {
            let mut cache = provider.cache.lock().await;
            if provider.refresh(&mut cache).await?.keys.is_empty() {
                return Err(OAuth2Error::KeysUnavailable);
            }
        }
        Ok(provider)
    }

    pub(in crate::broker) async fn key_for(
        &self,
        kid: &str,
    ) -> Result<Arc<DecodingKey>, OAuth2Error> {
        timeout(LOOKUP_TIMEOUT, self.resolve(kid))
            .await
            .map_err(|_| OAuth2Error::KeysUnavailable)?
    }

    async fn resolve(&self, kid: &str) -> Result<Arc<DecodingKey>, OAuth2Error> {
        let mut cache = self.cache.lock().await;
        let now = Instant::now();
        let fresh = cache
            .snapshot
            .as_ref()
            .filter(|snapshot| now - snapshot.loaded_at < CACHE_TTL);
        if let Some(key) = fresh.and_then(|snapshot| snapshot.keys.get(kid)) {
            return Ok(Arc::clone(key));
        }
        if cache
            .last_refresh_attempt
            .is_some_and(|attempt| now - attempt < REFRESH_INTERVAL)
        {
            return Err(if fresh.is_some() && cache.last_refresh_succeeded {
                OAuth2Error::InvalidToken
            } else {
                OAuth2Error::KeysUnavailable
            });
        }
        let snapshot = self.refresh(&mut cache).await?;
        snapshot
            .keys
            .get(kid)
            .cloned()
            .ok_or(OAuth2Error::InvalidToken)
    }

    #[tracing::instrument(name = "spool.broker.jwks.refresh", skip_all, err)]
    async fn refresh<'a>(&self, cache: &'a mut Cache) -> Result<&'a Snapshot, OAuth2Error> {
        // Record the attempt before awaiting the network so cancellation keeps the cooldown.
        cache.last_refresh_attempt = Some(Instant::now());
        cache.last_refresh_succeeded = false;
        let keys = timeout(FETCH_TIMEOUT, self.fetch_and_parse())
            .await
            .map_err(|_| OAuth2Error::KeysUnavailable)??;
        cache.last_refresh_succeeded = true;
        Ok(cache.snapshot.insert(Snapshot {
            keys,
            loaded_at: Instant::now(),
        }))
    }

    async fn fetch_and_parse(&self) -> Result<Keys, OAuth2Error> {
        let request = self
            .request
            .try_clone()
            .ok_or(OAuth2Error::KeysUnavailable)?;
        let mut response = self
            .client
            .execute(request)
            .await
            .map_err(|_| OAuth2Error::KeysUnavailable)?;
        if response.status() != StatusCode::OK
            || response
                .content_length()
                .is_some_and(|length| length > MAX_JWKS_BYTES as u64)
        {
            return Err(OAuth2Error::KeysUnavailable);
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|_| OAuth2Error::KeysUnavailable)?
        {
            if chunk.len() > MAX_JWKS_BYTES - bytes.len() {
                return Err(OAuth2Error::KeysUnavailable);
            }
            bytes.extend_from_slice(&chunk);
        }
        parse_jwks(&bytes)
    }

    #[cfg(test)]
    pub(super) async fn age_for_test(&self, age: Duration) {
        let mut cache = self.cache.lock().await;
        if let Some(snapshot) = &mut cache.snapshot {
            snapshot.loaded_at -= age;
        }
        if let Some(attempt) = &mut cache.last_refresh_attempt {
            *attempt -= age;
        }
    }
}
