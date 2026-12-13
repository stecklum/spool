use std::io::Read;
mod broker;
pub(crate) mod startup;
pub(crate) use broker::{BrokerConfig, TargetNetwork};

use std::{error::Error, fmt::Display, net::SocketAddr, str::FromStr};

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
        }
    }
}

impl Error for ConfigError {}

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
            reason: "non-loopback addresses require SPOOL_ALLOW_REMOTE_BIND=1",
        });
    }
    Ok(())
}

impl FromStr for ApiToken {
    type Err = ConfigError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::parse_named(value, "SPOOL_API_TOKEN")
    }
}

pub(crate) fn read_bounded(reader: &mut impl Read, limit: u64) -> std::io::Result<String> {
    let mut contents = String::new();
    reader.take(limit + 1).read_to_string(&mut contents)?;
    if contents.len() as u64 > limit {
        return Err(std::io::Error::other(
            "Administrative input exceeds its size limit.",
        ));
    }
    Ok(contents)
}
