use std::{error::Error, fmt::Display, net::SocketAddr, path::PathBuf, str::FromStr};

use reqwest::Url;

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
}

impl TryFrom<RawConfig> for Config {
    type Error = ConfigError;

    fn try_from(value: RawConfig) -> Result<Self, Self::Error> {
        let bind_addr = match value.bind_addr {
            Some(addr) => {
                let socket_addr =
                    SocketAddr::from_str(&addr).map_err(|_| ConfigError::Invalid {
                        name: "SPOOL_BIND_ADDR",
                        reason: "bind address could not be parsed",
                    })?;

                if !socket_addr.ip().is_loopback() {
                    return Err(ConfigError::Invalid {
                        name: "SPOOL_BIND_ADDR",
                        reason: "bind address is not a valid loopback address",
                    });
                }

                socket_addr
            }
            None => SocketAddr::from(([127, 0, 0, 1], 3000)),
        };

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
                let parsed = Url::parse(&url).map_err(|_| ConfigError::Invalid {
                    name: "SPOOL_DELIVERY_URL",
                    reason: "delivery url could not be parsed",
                })?;

                if !matches!(parsed.scheme(), "http" | "https")
                    || parsed.host_str().is_none()
                    || !parsed.username().is_empty()
                    || parsed.password().is_some()
                {
                    return Err(ConfigError::Invalid {
                        name: "SPOOL_DELIVERY_URL",
                        reason: "delivery URL must use HTTP(S), include a host and contain no credentials",
                    });
                }

                DeliveryMode::Http {
                    delivery_url: parsed,
                }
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

        let api_token = match value.api_token {
            Some(token) => {
                let is_valid = token.len() == 64 && token.bytes().all(|b| b.is_ascii_hexdigit());

                if !is_valid {
                    return Err(ConfigError::Invalid {
                        name: "SPOOL_API_TOKEN",
                        reason: "invalid api token",
                    });
                }

                ApiToken(token)
            }
            None => {
                return Err(ConfigError::Missing {
                    name: "SPOOL_API_TOKEN",
                });
            }
        };

        Ok(Self {
            bind_addr,
            journal_path,
            delivery,
            repair,
            api_token,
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

        let config = Config::try_from(raw_config)?;

        Ok(config)
    }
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
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn config_parses_and_rejects_invalid_values() {
        const TOKEN: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        let valid_raw = || RawConfig {
            bind_addr: Some("127.0.0.1:3000".to_owned()),
            journal_path: Some("data/events.jsonl".to_owned()),
            api_token: Some(TOKEN.to_owned()),
            ..RawConfig::default()
        };

        assert!(matches!(
            Config::try_from(RawConfig {
                api_token: None,
                ..valid_raw()
            }),
            Err(ConfigError::Missing {
                name: "SPOOL_API_TOKEN"
            })
        ));

        for (raw, expected_name) in [
            (
                RawConfig {
                    api_token: Some("abcd".to_owned()),
                    ..valid_raw()
                },
                "SPOOL_API_TOKEN",
            ),
            (
                RawConfig {
                    repair: Some("invalid".to_owned()),
                    ..valid_raw()
                },
                "SPOOL_REPAIR_TAIL",
            ),
            (
                RawConfig {
                    bind_addr: Some("0.0.0.0:3000".to_owned()),
                    ..valid_raw()
                },
                "SPOOL_BIND_ADDR",
            ),
            (
                RawConfig {
                    delivery: Some("not-a-url".to_owned()),
                    ..valid_raw()
                },
                "SPOOL_DELIVERY_URL",
            ),
            (
                RawConfig {
                    delivery: Some("ftp://example.com/file".to_owned()),
                    ..valid_raw()
                },
                "SPOOL_DELIVERY_URL",
            ),
            (
                RawConfig {
                    delivery: Some("http://user:password@127.0.0.1:4000/deliver".to_owned()),
                    ..valid_raw()
                },
                "SPOOL_DELIVERY_URL",
            ),
            (
                RawConfig {
                    delivery: Some("http://user@127.0.0.1:4000/deliver".to_owned()),
                    ..valid_raw()
                },
                "SPOOL_DELIVERY_URL",
            ),
            (
                RawConfig {
                    delivery: Some("http://:password@127.0.0.1:4000/deliver".to_owned()),
                    ..valid_raw()
                },
                "SPOOL_DELIVERY_URL",
            ),
        ] {
            assert!(
                matches!(
                    Config::try_from(raw),
                    Err(ConfigError::Invalid { name, .. }) if name == expected_name
                ),
                "expected an invalid configuration error for {expected_name}"
            );
        }

        let delivery_url = Url::parse("http://127.0.0.1:8080/deliver").unwrap();
        let mut failures = Vec::new();
        for (case, raw, bind_addr, journal_path, delivery, repair) in [
            (
                "defaults",
                RawConfig {
                    bind_addr: None,
                    journal_path: None,
                    ..valid_raw()
                },
                "127.0.0.1:3000",
                "events.jsonl",
                DeliveryMode::Console,
                RepairMode::Disabled,
            ),
            (
                "explicit bind address",
                RawConfig {
                    bind_addr: Some("127.0.0.1:4321".to_owned()),
                    ..valid_raw()
                },
                "127.0.0.1:4321",
                "data/events.jsonl",
                DeliveryMode::Console,
                RepairMode::Disabled,
            ),
            (
                "explicit default address",
                valid_raw(),
                "127.0.0.1:3000",
                "data/events.jsonl",
                DeliveryMode::Console,
                RepairMode::Disabled,
            ),
            (
                "HTTP delivery and repair",
                RawConfig {
                    delivery: Some(delivery_url.to_string()),
                    repair: Some("1".to_owned()),
                    ..valid_raw()
                },
                "127.0.0.1:3000",
                "data/events.jsonl",
                DeliveryMode::Http { delivery_url },
                RepairMode::Tail,
            ),
            (
                "HTTPS delivery",
                RawConfig {
                    delivery: Some("https://example.com/deliver".to_owned()),
                    ..valid_raw()
                },
                "127.0.0.1:3000",
                "data/events.jsonl",
                DeliveryMode::Http {
                    delivery_url: Url::parse("https://example.com/deliver").unwrap(),
                },
                RepairMode::Disabled,
            ),
        ] {
            match Config::try_from(raw) {
                Ok(config) => {
                    for (field, correct) in [
                        ("bind_addr", config.bind_addr == bind_addr.parse().unwrap()),
                        (
                            "journal_path",
                            config.journal_path.as_path() == std::path::Path::new(journal_path),
                        ),
                        ("delivery", config.delivery == delivery),
                        ("repair", config.repair == repair),
                        ("api_token", config.api_token.as_bytes() == TOKEN.as_bytes()),
                    ] {
                        if !correct {
                            failures.push(format!("{case}: {field} was not converted correctly"));
                        }
                    }
                }
                Err(error) => {
                    failures.push(format!("{case}: valid configuration rejected: {error}"))
                }
            }
        }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }
}
