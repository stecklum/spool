use std::{
    env,
    fs::File,
    io::Read,
    net::SocketAddr,
    path::{Path, PathBuf},
};

use crate::broker::{
    delivery::DeliveryTarget,
    operations::monitoring,
    security::{authorization::AuthorizationPolicy, oauth2::OAuth2Config},
    webhook::WebhookBinding,
};

use super::{ApiToken, ConfigError, parse_bind_addr, validate_bind_addr};

const TOKEN_FILE_LIMIT_BYTES: usize = 1024;
const TOKEN_SOURCES: &str = "SPOOL_API_TOKEN / SPOOL_API_TOKEN_FILE";

pub(crate) struct BrokerConfig {
    pub(crate) bind_addr: SocketAddr,
    pub(crate) allow_remote_bind: bool,
    pub(crate) database_path: PathBuf,
    pub(crate) api_token: ApiToken,
    pub(crate) webhook: Option<WebhookBinding>,
    pub(crate) oauth2: Option<OAuth2Config>,
    pub(crate) authorization: Option<AuthorizationPolicy>,
    pub(crate) monitoring: Option<Vec<monitoring::Target>>,
}

#[derive(Default)]
struct RawBrokerConfig {
    bind_addr: Option<String>,
    allow_remote_bind: Option<String>,
    database_path: Option<String>,
    api_token: Option<String>,
    api_token_file: Option<String>,
    webhook_namespace: Option<String>,
    webhook_target: Option<String>,
    webhook_url: Option<String>,
    oauth2_path: Option<String>,
    authorization_path: Option<String>,
    monitoring_path: Option<String>,
}

pub(crate) struct TargetNetwork {
    pub bind_addr: SocketAddr,
    pub database_path: PathBuf,
    allow_remote_bind: bool,
}

impl TargetNetwork {
    pub(crate) fn from_env() -> Result<Self, ConfigError> {
        Self::from_profile(false)
    }

    pub(crate) fn from_profile(local_defaults: bool) -> Result<Self, ConfigError> {
        let explicit_bind = read_env("SPOOL_BIND_ADDR")?;
        let explicit_remote = read_env("SPOOL_ALLOW_REMOTE_BIND")?;
        let implicit_container_bind =
            local_defaults && explicit_bind.is_none() && explicit_remote.is_none();
        let bind_addr = if implicit_container_bind {
            SocketAddr::from(([0, 0, 0, 0], 3000))
        } else {
            parse_bind_addr(explicit_bind.as_deref())?
        };
        let allow_remote_bind =
            implicit_container_bind || allow_remote_bind(explicit_remote.as_deref())?;
        let database_path = database_path(read_env("SPOOL_BROKER_DB")?)?;
        let network = Self {
            bind_addr,
            database_path,
            allow_remote_bind,
        };
        network.validate_listener(bind_addr)?;
        Ok(network)
    }

    pub(crate) fn validate_listener(&self, address: SocketAddr) -> Result<(), ConfigError> {
        validate_bind_addr(address, self.allow_remote_bind)
    }
}

impl BrokerConfig {
    pub(crate) fn from_env(managed: bool) -> Result<Self, ConfigError> {
        let optional = |name| if managed { Ok(None) } else { read_env(name) };
        RawBrokerConfig {
            bind_addr: read_env("SPOOL_BIND_ADDR")?,
            allow_remote_bind: read_env("SPOOL_ALLOW_REMOTE_BIND")?,
            database_path: read_env("SPOOL_BROKER_DB")?,
            api_token: read_env("SPOOL_API_TOKEN")?,
            api_token_file: read_env("SPOOL_API_TOKEN_FILE")?,
            webhook_namespace: optional("SPOOL_WEBHOOK_NAMESPACE")?,
            webhook_target: optional("SPOOL_WEBHOOK_TARGET")?,
            webhook_url: optional("SPOOL_WEBHOOK_URL")?,
            oauth2_path: optional("SPOOL_OAUTH2_CONFIG")?,
            authorization_path: optional("SPOOL_AUTHORIZATION_CONFIG")?,
            monitoring_path: optional("SPOOL_MONITORING_CONFIG")?,
        }
        .try_into()
    }

    pub(crate) fn validate_listener(&self, address: SocketAddr) -> Result<(), ConfigError> {
        validate_bind_addr(address, self.allow_remote_bind)
    }
}

impl TryFrom<RawBrokerConfig> for BrokerConfig {
    type Error = ConfigError;

    fn try_from(raw: RawBrokerConfig) -> Result<Self, Self::Error> {
        let bind_addr = parse_bind_addr(raw.bind_addr.as_deref())?;
        let allow_remote_bind = allow_remote_bind(raw.allow_remote_bind.as_deref())?;
        validate_bind_addr(bind_addr, allow_remote_bind)?;
        let database_path = database_path(raw.database_path)?;
        let api_token = bootstrap_token(raw.api_token.as_deref(), raw.api_token_file.as_deref())?;
        let webhook = match (raw.webhook_namespace, raw.webhook_target, raw.webhook_url) {
            (None, None, None) => None,
            (Some(namespace), Some(target), Some(url)) => {
                let namespace = namespace.parse().map_err(|_| ConfigError::Invalid {
                    name: "SPOOL_WEBHOOK_NAMESPACE",
                    reason: "expected a valid namespace name",
                })?;
                let target =
                    DeliveryTarget::parse_reference(&target).ok_or(ConfigError::Invalid {
                        name: "SPOOL_WEBHOOK_TARGET",
                        reason: "expected queue:<name> or subscription:<topic>/<name>",
                    })?;
                Some(WebhookBinding::try_new(namespace, target, &url).map_err(|_| ConfigError::Invalid {
                    name: "SPOOL_WEBHOOK_URL",
                    reason: "expected an HTTP(S) URL with a host and without credentials or fragments",
                })?)
            }
            _ => {
                return Err(ConfigError::Invalid {
                    name: "SPOOL_WEBHOOK_NAMESPACE / SPOOL_WEBHOOK_TARGET / SPOOL_WEBHOOK_URL",
                    reason: "all three webhook variables must be specified together",
                });
            }
        };

        let oauth2 = raw
            .oauth2_path
            .as_deref()
            .map(|path| {
                OAuth2Config::load(Path::new(path)).map_err(|reason| ConfigError::Invalid {
                    name: "SPOOL_OAUTH2_CONFIG",
                    reason,
                })
            })
            .transpose()?;
        let authorization = raw
            .authorization_path
            .as_deref()
            .map(|path| {
                AuthorizationPolicy::load(Path::new(path)).map_err(|reason| ConfigError::Invalid {
                    name: "SPOOL_AUTHORIZATION_CONFIG",
                    reason,
                })
            })
            .transpose()?;

        let monitoring = raw
            .monitoring_path
            .as_deref()
            .map(|path| {
                monitoring::load(Path::new(path)).map_err(|reason| ConfigError::Invalid {
                    name: "SPOOL_MONITORING_CONFIG",
                    reason,
                })
            })
            .transpose()?;

        Ok(Self {
            bind_addr,
            allow_remote_bind,
            database_path,
            api_token,
            webhook,
            oauth2,
            authorization,
            monitoring,
        })
    }
}

fn allow_remote_bind(value: Option<&str>) -> Result<bool, ConfigError> {
    match value {
        None => Ok(false),
        Some("1") => Ok(true),
        Some(_) => Err(ConfigError::Invalid {
            name: "SPOOL_ALLOW_REMOTE_BIND",
            reason: "expected value 1",
        }),
    }
}

fn database_path(value: Option<String>) -> Result<PathBuf, ConfigError> {
    let path = value.unwrap_or_else(|| "spool.db".into());
    if path.is_empty() {
        return Err(ConfigError::Invalid {
            name: "SPOOL_BROKER_DB",
            reason: "database path must not be empty",
        });
    }
    Ok(path.into())
}

fn bootstrap_token(value: Option<&str>, file: Option<&str>) -> Result<ApiToken, ConfigError> {
    match (value, file) {
        (Some(value), None) => value.parse(),
        (None, Some(path)) => {
            let contents = read_token_file(Path::new(path))?;
            let value = contents
                .strip_suffix("\r\n")
                .or_else(|| contents.strip_suffix('\n'))
                .unwrap_or(contents.as_str());
            ApiToken::parse_named(value, "SPOOL_API_TOKEN_FILE")
        }
        (None, None) => Err(ConfigError::Missing {
            name: TOKEN_SOURCES,
        }),
        (Some(_), Some(_)) => Err(ConfigError::Invalid {
            name: TOKEN_SOURCES,
            reason: "only one bootstrap token source may be set",
        }),
    }
}

fn read_token_file(path: &Path) -> Result<String, ConfigError> {
    let mut contents = Vec::new();
    File::open(path)
        .and_then(|file| {
            file.take((TOKEN_FILE_LIMIT_BYTES + 1) as u64)
                .read_to_end(&mut contents)
        })
        .map_err(|_| ConfigError::Invalid {
            name: "SPOOL_API_TOKEN_FILE",
            reason: "could not read bootstrap token file",
        })?;
    if contents.len() > TOKEN_FILE_LIMIT_BYTES {
        return Err(ConfigError::Invalid {
            name: "SPOOL_API_TOKEN_FILE",
            reason: "bootstrap token file exceeds 1024 bytes",
        });
    }
    String::from_utf8(contents).map_err(|_| ConfigError::Invalid {
        name: "SPOOL_API_TOKEN_FILE",
        reason: "bootstrap token file must be UTF-8",
    })
}

fn read_env(name: &'static str) -> Result<Option<String>, ConfigError> {
    match env::var(name) {
        Ok(value) => Ok(Some(value)),
        Err(env::VarError::NotPresent) => Ok(None),
        Err(env::VarError::NotUnicode(_)) => Err(ConfigError::NonUnicode { name }),
    }
}

#[cfg(test)]
mod tests;
