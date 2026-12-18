use std::{
    collections::HashSet,
    fs::File,
    io::Read,
    net::{IpAddr, SocketAddr},
    path::{Path, PathBuf},
    time::Duration,
};

use reqwest::Url;
use serde::{Deserialize, Deserializer, de::Error as _};

use super::AccessError;

const MAX_CONFIG_BYTES: u64 = 128 * 1024;
const MAX_API_KEY_TTL: Duration = Duration::from_secs(90 * 24 * 60 * 60);
const MAX_DATA_TOKEN_TTL: Duration = Duration::from_secs(15 * 60);
const MAX_MANAGEMENT_TOKEN_TTL: Duration = Duration::from_secs(5 * 60);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct AccessConfig {
    version: u8,
    pub data: DataConfig,
    pub management: Option<ManagementConfig>,
    pub control: ControlConfig,
    pub amqp: Option<AmqpConfig>,
    pub amqp_websockets: Option<AmqpWebSocketsConfig>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct AmqpWebSocketsConfig {
    pub trusted_proxies: Vec<IpAddr>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct AmqpConfig {
    #[serde(default = "amqp_bind_addr")]
    pub bind_addr: SocketAddr,
    pub tls_cert_file: PathBuf,
    pub tls_key_file: PathBuf,
}

fn amqp_bind_addr() -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], 5671))
}

impl AccessConfig {
    pub(crate) fn amqp_enabled(&self) -> bool {
        self.amqp.is_some() || self.amqp_websockets.is_some()
    }

    #[cfg(unix)]
    pub(crate) fn local(socket: PathBuf, uid: u32) -> Result<Self, AccessError> {
        let config = Self {
            version: 1,
            data: DataConfig {
                api_keys: ApiKeyConfig {
                    enabled: true,
                    max_ttl: Duration::from_secs(24 * 60 * 60),
                },
                oauth2: None,
            },
            management: None,
            control: ControlConfig {
                socket,
                allowed_uids: vec![uid],
            },
            amqp: None,
            amqp_websockets: None,
        };
        config.validate()?;
        Ok(config)
    }

    pub(crate) fn from_env() -> Result<Option<Self>, AccessError> {
        std::env::var_os("SPOOL_AUTH_CONFIG")
            .map(|path| Self::load(Path::new(&path)))
            .transpose()
    }

    pub(crate) fn load(path: &Path) -> Result<Self, AccessError> {
        let mut bytes = Vec::new();
        File::open(path)
            .map_err(|_| {
                AccessError::Invalid("could not open target authentication configuration")
            })?
            .take(MAX_CONFIG_BYTES + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| {
                AccessError::Invalid("could not read target authentication configuration")
            })?;
        Self::parse(&bytes)
    }

    fn parse(bytes: &[u8]) -> Result<Self, AccessError> {
        if bytes.len() as u64 > MAX_CONFIG_BYTES {
            return Err(AccessError::Invalid(
                "target authentication configuration exceeds 128 KiB",
            ));
        }
        let source = std::str::from_utf8(bytes).map_err(|_| {
            AccessError::Invalid("target authentication configuration must be UTF-8")
        })?;
        let config: Self = toml::from_str(source).map_err(|_| {
            AccessError::Invalid("invalid target authentication TOML configuration")
        })?;
        config.validate()?;
        Ok(config)
    }

    fn validate(&self) -> Result<(), AccessError> {
        if self.version != 1 {
            return Err(AccessError::Invalid(
                "unsupported target authentication configuration version",
            ));
        }
        if self.data.api_keys.max_ttl > MAX_API_KEY_TTL {
            return Err(AccessError::Invalid("API key lifetime exceeds ninety days"));
        }
        if !self.data.api_keys.enabled && self.data.oauth2.is_none() {
            return Err(AccessError::Invalid(
                "configure at least one data authentication method",
            ));
        }
        if let Some(oauth2) = &self.data.oauth2 {
            oauth2.validate(MAX_DATA_TOKEN_TTL)?;
        }
        if let Some(management) = &self.management {
            management.validate()?;
            if self.data.oauth2.as_ref().is_some_and(|data| {
                data.audience == management.oauth2.audience
                    || data.audience == management.oidc.client_id
            }) {
                return Err(AccessError::Invalid(
                    "data and management token audiences must differ",
                ));
            }
        }
        if let Some(amqp) = &self.amqp
            && (amqp.bind_addr.port() == 0
                || !amqp.tls_cert_file.is_absolute()
                || !amqp.tls_key_file.is_absolute())
        {
            return Err(AccessError::Invalid(
                "AMQP requires a nonzero port and absolute TLS certificate and key paths",
            ));
        }
        if let Some(websockets) = &self.amqp_websockets {
            let mut peers = HashSet::new();
            if !(1..=32).contains(&websockets.trusted_proxies.len())
                || websockets.trusted_proxies.iter().any(|ip| {
                    let ip = ip.to_canonical();
                    ip.is_unspecified() || ip.is_multicast() || !peers.insert(ip)
                })
            {
                return Err(AccessError::Invalid(
                    "AMQP WebSockets require 1 to 32 distinct trusted proxy addresses",
                ));
            }
        }
        if self.amqp_enabled() && !cfg!(all(unix, feature = "amqp")) {
            return Err(AccessError::Invalid(
                "AMQP support is not available in this build",
            ));
        }
        self.control.validate()
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct DataConfig {
    pub api_keys: ApiKeyConfig,
    pub oauth2: Option<OAuthProfile>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ApiKeyConfig {
    pub enabled: bool,
    #[serde(deserialize_with = "duration")]
    pub max_ttl: Duration,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ManagementConfig {
    pub bind_addr: SocketAddr,
    #[serde(deserialize_with = "https_url")]
    pub origin: Url,
    pub oidc: OidcConfig,
    pub oauth2: OAuthProfile,
}

impl ManagementConfig {
    fn validate(&self) -> Result<(), AccessError> {
        if self.bind_addr.port() == 0 || self.origin.path() != "/" || self.origin.query().is_some()
        {
            return Err(AccessError::Invalid(
                "management requires a fixed listen port and HTTPS origin",
            ));
        }
        self.oidc.validate()?;
        self.oauth2.validate(MAX_MANAGEMENT_TOKEN_TTL)?;
        if self.oauth2.audience == self.oidc.client_id {
            return Err(AccessError::Invalid(
                "management API audience and console client ID must differ",
            ));
        }
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct OidcConfig {
    pub issuer: String,
    pub client_id: String,
    pub client_secret_file: PathBuf,
    #[serde(deserialize_with = "duration")]
    pub idle_timeout: Duration,
    #[serde(deserialize_with = "duration")]
    pub absolute_timeout: Duration,
    #[serde(deserialize_with = "duration")]
    pub privileged_max_auth_age: Duration,
    pub privileged_acr: String,
}

impl OidcConfig {
    fn validate(&self) -> Result<(), AccessError> {
        validate_issuer(&self.issuer)?;
        if !valid_external_id(&self.client_id)
            || !valid_external_id(&self.privileged_acr)
            || !self.client_secret_file.is_absolute()
        {
            return Err(AccessError::Invalid(
                "configure an OIDC client, absolute secret file, and privilege ACR",
            ));
        }
        if self.idle_timeout > Duration::from_secs(30 * 60)
            || self.absolute_timeout > Duration::from_secs(8 * 60 * 60)
            || self.idle_timeout > self.absolute_timeout
            || self.privileged_max_auth_age > Duration::from_secs(5 * 60)
        {
            return Err(AccessError::Invalid("invalid OIDC session lifetime"));
        }
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct OAuthProfile {
    pub issuer: String,
    #[serde(deserialize_with = "https_url")]
    pub jwks_url: Url,
    pub audience: String,
    #[serde(deserialize_with = "duration")]
    pub max_token_ttl: Duration,
}

impl OAuthProfile {
    fn validate(&self, max_ttl: Duration) -> Result<(), AccessError> {
        validate_issuer(&self.issuer)?;
        if !valid_external_id(&self.audience) {
            return Err(AccessError::Invalid("invalid OAuth2 audience"));
        }
        if self.max_token_ttl > max_ttl {
            return Err(AccessError::Invalid(
                "OAuth2 token lifetime exceeds the limit for this listener",
            ));
        }
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ControlConfig {
    pub socket: PathBuf,
    pub allowed_uids: Vec<u32>,
}

impl ControlConfig {
    fn validate(&self) -> Result<(), AccessError> {
        let socket = self.socket.as_os_str().as_encoded_bytes();
        if !self.socket.is_absolute()
            || self.socket.file_name().is_none()
            || socket.len() > 107
            || socket.contains(&0)
        {
            return Err(AccessError::Invalid("invalid control socket path"));
        }
        let unique: HashSet<_> = self.allowed_uids.iter().collect();
        if unique.is_empty() || unique.len() > 64 || unique.len() != self.allowed_uids.len() {
            return Err(AccessError::Invalid("invalid control socket UID allowlist"));
        }
        Ok(())
    }
}

pub(super) fn validate_issuer(issuer: &str) -> Result<(), AccessError> {
    let url = parse_https(issuer).ok_or(AccessError::Invalid("issuer must use HTTPS"))?;
    if issuer.len() > 512 || url.query().is_some() {
        return Err(AccessError::Invalid("invalid issuer URL"));
    }
    Ok(())
}

pub(super) fn valid_external_id(value: &str) -> bool {
    (1..=256).contains(&value.len()) && !value.chars().any(|c| c.is_control() || c.is_whitespace())
}

fn https_url<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Url, D::Error> {
    let input = String::deserialize(deserializer)?;
    parse_https(&input).ok_or_else(|| D::Error::custom("expected an HTTPS URL"))
}

fn parse_https(input: &str) -> Option<Url> {
    input.strip_prefix("https://")?;
    crate::broker::security::oauth2::parse_https_endpoint(input)
}

fn duration<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Duration, D::Error> {
    let raw = String::deserialize(deserializer)?;
    let invalid = || D::Error::custom("expected a positive duration with s, m, or h suffix");
    let (value, suffix) = raw
        .split_at_checked(raw.len().checked_sub(1).ok_or_else(invalid)?)
        .ok_or_else(invalid)?;
    let multiplier = match suffix {
        "s" => 1,
        "m" => 60,
        "h" => 3600,
        _ => return Err(invalid()),
    };
    if !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(invalid());
    }
    let seconds = value
        .parse::<u64>()
        .ok()
        .and_then(|seconds| seconds.checked_mul(multiplier))
        .filter(|seconds| *seconds != 0)
        .ok_or_else(invalid)?;
    Ok(Duration::from_secs(seconds))
}

#[cfg(test)]
mod tests {
    use super::*;

    const LOCAL: &str = r#"
version = 1
[data.api_keys]
enabled = true
max_ttl = "2160h"
[control]
socket = "/run/spool-control/admin.sock"
allowed_uids = [20001]
"#;

    #[test]
    fn validates_standalone_profile() {
        let config = AccessConfig::parse(LOCAL.as_bytes()).unwrap();
        assert_eq!(config.data.api_keys.max_ttl, MAX_API_KEY_TTL);
        for invalid in [
            LOCAL.replace("2160h", "2161h"),
            LOCAL.replace("2160h", "💡"),
            LOCAL.replace("enabled = true", "enabled = false"),
            LOCAL.replace("20001", "20001, 20001"),
            LOCAL.replace("/run/spool-control", "relative"),
        ] {
            assert!(AccessConfig::parse(invalid.as_bytes()).is_err());
        }
    }

    #[test]
    fn websockets_require_explicit_proxy_peers_and_an_amqp_build() {
        assert!(
            !AccessConfig::parse(LOCAL.as_bytes())
                .unwrap()
                .amqp_enabled()
        );
        let parse = |peers: &str| {
            AccessConfig::parse(
                format!("{LOCAL}\n[amqp_websockets]\ntrusted_proxies = [{peers}]").as_bytes(),
            )
        };
        let valid = parse(r#""127.0.0.1", "::1""#);
        if cfg!(all(unix, feature = "amqp")) {
            let config = valid.unwrap();
            assert!(config.amqp_enabled());
            assert!(config.amqp.is_none());
        } else {
            assert!(valid.is_err());
        }
        for peers in [
            "",
            r#""0.0.0.0""#,
            r#""::""#,
            r#""10.0.0.0/8""#,
            r#""127.0.0.1", "::ffff:127.0.0.1""#,
        ] {
            assert!(parse(peers).is_err());
        }
    }

    #[test]
    fn validates_optional_amqp_tls_configuration() {
        let config = format!(
            r#"{LOCAL}
[amqp]
tls_cert_file = "/etc/spool/tls/fullchain.pem"
tls_key_file = "/run/secrets/spool-amqp-key.pem"
"#
        );
        if cfg!(all(unix, feature = "amqp")) {
            let amqp = AccessConfig::parse(config.as_bytes())
                .unwrap()
                .amqp
                .unwrap();
            assert_eq!(amqp.bind_addr, "127.0.0.1:5671".parse().unwrap());
        } else {
            assert!(AccessConfig::parse(config.as_bytes()).is_err());
        }
        let relative = config.replace("/run/secrets/", "secrets/");
        assert!(AccessConfig::parse(relative.as_bytes()).is_err());
    }

    #[test]
    fn rejects_shared_audience_and_excessive_jwt_lifetime() {
        let shared = format!(
            r#"{LOCAL}
[data.oauth2]
issuer = "https://id.example.net/"
jwks_url = "https://id.example.net/keys"
audience = "shared"
max_token_ttl = "15m"
[management]
bind_addr = "127.0.0.1:3001"
origin = "https://ops.example.net"
[management.oauth2]
issuer = "https://id.example.net/"
jwks_url = "https://id.example.net/keys"
audience = "shared"
max_token_ttl = "5m"
[management.oidc]
issuer = "https://id.example.net/"
client_id = "console"
client_secret_file = "/run/secrets/oidc"
idle_timeout = "30m"
absolute_timeout = "8h"
privileged_max_auth_age = "5m"
privileged_acr = "phishing-resistant"
"#
        );
        assert!(AccessConfig::parse(shared.as_bytes()).is_err());
        let distinct = shared.replacen("audience = \"shared\"", "audience = \"data\"", 1);
        assert!(AccessConfig::parse(distinct.as_bytes()).is_ok());
        let too_long = distinct.replace("15m", "16m");
        assert!(AccessConfig::parse(too_long.as_bytes()).is_err());
    }
}
