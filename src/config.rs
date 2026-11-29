mod broker;
pub(crate) use broker::{AppMode, BrokerConfig};

#[cfg(test)]
mod tests;

use std::{error::Error, fmt::Display, fs, io, net::SocketAddr, path::PathBuf, str::FromStr};

use reqwest::Url;

use crate::routing::{RoutingError, RoutingTable};

#[derive(Debug)]
pub(crate) enum ConfigError {
    Missing {
        name: &'static str,
    },
    Invalid {
        name: &'static str,
        reason: &'static str,
    },
    NonUnicode {
        name: &'static str,
    },
    ReadRoutes {
        path: PathBuf,
        source: io::Error,
    },
    InvalidRoutes {
        path: PathBuf,
        source: RoutingError,
    },
}

impl Display for ConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ConfigError::Missing { name } => write!(f, "missing configuration value: {}", name),
            ConfigError::Invalid { name, reason } => {
                write!(
                    f,
                    "invalid configuration value {}. reason: {}",
                    name, reason
                )
            }
            ConfigError::NonUnicode { name } => {
                writeln!(f, "non-unicode configuration value: {}", name)
            }
            ConfigError::ReadRoutes { path, source } => {
                write!(
                    f,
                    "could not read SPOOL_ROUTES_FILE {}: {source}",
                    path.display()
                )
            }
            ConfigError::InvalidRoutes { path, source } => {
                write!(f, "invalid SPOOL_ROUTES_FILE {}: {source}", path.display())
            }
        }
    }
}

impl Error for ConfigError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::ReadRoutes { source, .. } => Some(source),
            Self::InvalidRoutes { source, .. } => Some(source),
            _ => None,
        }
    }
}

#[derive(Default)]
pub(crate) struct RawConfig {
    pub(crate) bind_addr: Option<String>,
    pub(crate) journal_path: Option<String>,
    pub(crate) delivery: Option<String>,
    pub(crate) repair: Option<String>,
    pub(crate) api_token: Option<String>,
}

pub(crate) struct Config {
    pub(crate) bind_addr: SocketAddr,
    pub(crate) journal_path: PathBuf,
    pub(crate) delivery: DeliveryMode,
    pub(crate) repair: RepairMode,
    pub(crate) api_token: ApiToken,
    pub(crate) routing: Option<RoutingTable>,
}

impl TryFrom<RawConfig> for Config {
    type Error = ConfigError;

    fn try_from(value: RawConfig) -> Result<Self, Self::Error> {
        let bind_addr = parse_bind_addr(value.bind_addr.as_deref())?;
        validate_bind_addr(bind_addr, false)?;

        let journal_path = match value.journal_path {
            Some(path) => {
                if path.is_empty() {
                    return Err(ConfigError::Invalid {
                        name: "SPOOL_JOURNAL_PATH",
                        reason: "the journal path must not be empty",
                    });
                }

                if !path.ends_with("jsonl") {
                    return Err(ConfigError::Invalid {
                        name: "SPOOL_JOURNAL_PATH",
                        reason: "the journal path needs to be a valid jsonl path",
                    });
                }

                PathBuf::from(path)
            }
            None => PathBuf::from("events.jsonl"),
        };

        let delivery = match value.delivery {
            Some(url) => {
                let delivery_url =
                    parse_delivery_url(&url).map_err(|reason| ConfigError::Invalid {
                        name: "SPOOL_DELIVERY_URL",
                        reason,
                    })?;
                DeliveryMode::Http { delivery_url }
            }
            None => DeliveryMode::Console,
        };

        let repair = match value.repair {
            Some(repair) => match RepairMode::from_str(&repair) {
                Ok(_) => RepairMode::Tail,
                Err(error) => {
                    return Err(ConfigError::Invalid {
                        name: "SPOOL_REPAIR_TAIL",
                        reason: error,
                    });
                }
            },
            None => RepairMode::Disabled,
        };

        let api_token = parse_api_token(value.api_token.as_deref())?;

        Ok(Self {
            bind_addr,
            journal_path,
            delivery,
            repair,
            api_token,
            routing: None,
        })
    }
}

impl Config {
    pub(crate) fn from_env() -> Result<Self, ConfigError> {
        let mut raw_config = RawConfig::default();

        match std::env::var("SPOOL_BIND_ADDR") {
            Ok(bind_addr) => raw_config.bind_addr = Some(bind_addr),
            Err(error) => match error {
                std::env::VarError::NotPresent => raw_config.bind_addr = None,
                std::env::VarError::NotUnicode(_os_string) => {
                    return Err(ConfigError::NonUnicode {
                        name: "SPOOL_BIND_ADDR",
                    });
                }
            },
        }

        match std::env::var("SPOOL_JOURNAL_PATH") {
            Ok(journal_path) => raw_config.journal_path = Some(journal_path),
            Err(error) => match error {
                std::env::VarError::NotPresent => raw_config.journal_path = None,
                std::env::VarError::NotUnicode(_os_string) => {
                    return Err(ConfigError::NonUnicode {
                        name: "SPOOL_JOURNAL_PATH",
                    });
                }
            },
        }

        match std::env::var("SPOOL_DELIVERY_URL") {
            Ok(delivery_url) => raw_config.delivery = Some(delivery_url),
            Err(error) => match error {
                std::env::VarError::NotPresent => raw_config.delivery = None,
                std::env::VarError::NotUnicode(_os_string) => {
                    return Err(ConfigError::NonUnicode {
                        name: "SPOOL_DELIVERY_URL",
                    });
                }
            },
        }

        match std::env::var("SPOOL_REPAIR_TAIL") {
            Ok(repair_tail) => raw_config.repair = Some(repair_tail),
            Err(error) => match error {
                std::env::VarError::NotPresent => raw_config.repair = None,
                std::env::VarError::NotUnicode(_os_string) => {
                    return Err(ConfigError::NonUnicode {
                        name: "SPOOL_REPAIR_TAIL",
                    });
                }
            },
        }

        match std::env::var("SPOOL_API_TOKEN") {
            Ok(api_token) => raw_config.api_token = Some(api_token),
            Err(error) => match error {
                std::env::VarError::NotPresent => raw_config.api_token = None,
                std::env::VarError::NotUnicode(_os_string) => {
                    return Err(ConfigError::NonUnicode {
                        name: "SPOOL_API_TOKEN",
                    });
                }
            },
        }

        let mut config = Self::try_from(raw_config)?;
        if let Some(path) = std::env::var_os("SPOOL_ROUTES_FILE") {
            let path = PathBuf::from(path);
            let content = fs::read_to_string(&path).map_err(|source| ConfigError::ReadRoutes {
                path: path.clone(),
                source,
            })?;
            config.routing = Some(
                RoutingTable::from_toml(&content)
                    .map_err(|source| ConfigError::InvalidRoutes { path, source })?,
            );
        }
        Ok(config)
    }
}

pub(crate) fn parse_delivery_url(value: &str) -> Result<Url, &'static str> {
    let parsed = Url::parse(value).map_err(|_| "delivery url could not be parsed")?;
    if !matches!(parsed.scheme(), "http" | "https")
        || parsed.host_str().is_none()
        || !parsed.username().is_empty()
        || parsed.password().is_some()
    {
        return Err("delivery URL must use HTTP(S), include a host and contain no credentials");
    }
    Ok(parsed)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum DeliveryMode {
    Console,
    Http { delivery_url: Url },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RepairMode {
    Disabled,
    Tail,
}

impl FromStr for RepairMode {
    type Err = &'static str;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "1" => Ok(Self::Tail),
            _ => Err("expected value 1"),
        }
    }
}

#[derive(Clone)]
pub(crate) struct ApiToken(String);

impl std::fmt::Debug for ApiToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ApiToken([REDACTED])")
    }
}

impl ApiToken {
    pub(crate) fn as_bytes(&self) -> &[u8] {
        self.0.as_bytes()
    }

    fn parse_named(value: &str, name: &'static str) -> Result<Self, ConfigError> {
        if value.len() != 64 || !value.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return Err(ConfigError::Invalid {
                name,
                reason: "invalid api token",
            });
        }
        Ok(Self(value.into()))
    }
}

fn parse_bind_addr(value: Option<&str>) -> Result<SocketAddr, ConfigError> {
    let Some(value) = value else {
        return Ok(SocketAddr::from(([127, 0, 0, 1], 3000)));
    };
    value.parse().map_err(|_| ConfigError::Invalid {
        name: "SPOOL_BIND_ADDR",
        reason: "bind address could not be parsed",
    })
}

fn validate_bind_addr(address: SocketAddr, allow_remote_bind: bool) -> Result<(), ConfigError> {
    if !address.ip().is_loopback() && !allow_remote_bind {
        return Err(ConfigError::Invalid {
            name: "SPOOL_BIND_ADDR",
            reason: "non-loopback addresses require broker mode and SPOOL_ALLOW_REMOTE_BIND=1",
        });
    }
    Ok(())
}

fn parse_api_token(value: Option<&str>) -> Result<ApiToken, ConfigError> {
    value
        .ok_or(ConfigError::Missing {
            name: "SPOOL_API_TOKEN",
        })?
        .parse()
}

impl FromStr for ApiToken {
    type Err = ConfigError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::parse_named(value, "SPOOL_API_TOKEN")
    }
}
