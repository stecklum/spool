use std::{error::Error, fmt, time::SystemTime};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

use super::message::EntityName;

pub(crate) mod authorization;
pub(crate) mod oauth2;
pub(crate) mod rate_limit;

#[cfg(test)]
mod tests;

const API_KEY_PREFIX: &str = "spool_k1";
const ID_WIRE_LEN: usize = 22;
const SECRET_WIRE_LEN: usize = 43;
const API_KEY_WIRE_LEN: usize = API_KEY_PREFIX.len() + ID_WIRE_LEN + SECRET_WIRE_LEN + 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct ApiKeyId([u8; 16]);

impl ApiKeyId {
    pub(crate) fn to_wire_string(self) -> String {
        URL_SAFE_NO_PAD.encode(self.0)
    }

    pub(crate) fn try_from_wire(value: &str) -> Result<Self, InvalidApiKey> {
        decode_canonical(value, ID_WIRE_LEN).map(Self)
    }
}

pub(crate) struct ApiKeySecret([u8; 32]);

impl ApiKeySecret {
    pub(crate) fn digest(&self) -> SecretDigest {
        SecretDigest::from_bytes(Sha256::digest(self.0.as_slice()).into())
    }
}

impl fmt::Debug for ApiKeySecret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ApiKeySecret([REDACTED])")
    }
}

pub(crate) struct SecretDigest([u8; 32]);

impl SecretDigest {
    pub(crate) fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    pub(crate) fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    pub(crate) fn matches(&self, other: &Self) -> bool {
        bool::from(self.0.ct_eq(&other.0))
    }
}

impl fmt::Debug for SecretDigest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SecretDigest([REDACTED])")
    }
}

#[derive(Debug)]
pub(crate) struct ApiKey {
    id: ApiKeyId,
    secret: ApiKeySecret,
}

impl ApiKey {
    pub(crate) fn generate() -> Result<Self, ApiKeyGenerationError> {
        let mut id = [0; 16];
        getrandom::fill(&mut id).map_err(ApiKeyGenerationError)?;
        let mut secret = ApiKeySecret([0; 32]);
        getrandom::fill(&mut secret.0).map_err(ApiKeyGenerationError)?;
        Ok(Self {
            id: ApiKeyId(id),
            secret,
        })
    }

    pub(crate) fn try_from_wire(value: &str) -> Result<Self, InvalidApiKey> {
        if value.len() != API_KEY_WIRE_LEN {
            return Err(InvalidApiKey);
        }
        let mut parts = value.split('.');
        let (Some(API_KEY_PREFIX), Some(id), Some(secret), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err(InvalidApiKey);
        };
        Ok(Self {
            id: ApiKeyId::try_from_wire(id)?,
            secret: ApiKeySecret(decode_canonical(secret, SECRET_WIRE_LEN)?),
        })
    }

    pub(crate) fn to_wire_string(&self) -> String {
        let mut wire = String::with_capacity(API_KEY_WIRE_LEN);
        wire.push_str(API_KEY_PREFIX);
        wire.push('.');
        URL_SAFE_NO_PAD.encode_string(self.id.0, &mut wire);
        wire.push('.');
        URL_SAFE_NO_PAD.encode_string(self.secret.0.as_slice(), &mut wire);
        wire
    }

    pub(crate) fn id(&self) -> ApiKeyId {
        self.id
    }

    pub(crate) fn digest(&self) -> SecretDigest {
        self.secret.digest()
    }
}

fn decode_canonical<const N: usize>(
    value: &str,
    wire_len: usize,
) -> Result<[u8; N], InvalidApiKey> {
    if value.len() != wire_len {
        return Err(InvalidApiKey);
    }
    // This engine rejects padding, non-Base64url characters, and nonzero trailing bits.
    let mut bytes = [0; N];
    let decoded_len = URL_SAFE_NO_PAD
        .decode_slice(value, &mut bytes)
        .map_err(|_| InvalidApiKey)?;
    if decoded_len != N {
        return Err(InvalidApiKey);
    }
    Ok(bytes)
}

#[derive(Debug)]
pub(crate) struct InvalidApiKey;

impl fmt::Display for InvalidApiKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("invalid API key format")
    }
}

impl Error for InvalidApiKey {}

#[derive(Debug)]
pub(crate) struct ApiKeyGenerationError(getrandom::Error);

impl fmt::Display for ApiKeyGenerationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("failed to generate API key")
    }
}

impl Error for ApiKeyGenerationError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(&self.0)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ApiKeyIdentity {
    pub(crate) namespace: EntityName,
    pub(crate) application: EntityName,
    pub(crate) key_id: ApiKeyId,
    pub(crate) expires_at: Option<SystemTime>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OAuth2Identity {
    pub(crate) issuer: String,
    pub(crate) subject: String,
    pub(crate) client_id: String,
    pub(crate) namespace: EntityName,
    pub(crate) application: EntityName,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Principal {
    Bootstrap,
    ApiKey(ApiKeyIdentity),
    OAuth2(OAuth2Identity),
}

#[derive(Debug)]
pub(crate) struct ApiKeyInfo {
    pub(crate) id: ApiKeyId,
    pub(crate) namespace: EntityName,
    pub(crate) application: EntityName,
    pub(crate) created_at: SystemTime,
    pub(crate) revoked_at: Option<SystemTime>,
    pub(crate) expires_at: Option<SystemTime>,
}

#[derive(Debug)]
pub(crate) struct IssuedApiKey {
    pub(crate) info: ApiKeyInfo,
    pub(crate) credential: ApiKey,
}
