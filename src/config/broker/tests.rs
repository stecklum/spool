use super::*;

fn raw_config() -> RawBrokerConfig {
    RawBrokerConfig {
        api_token: Some("a".repeat(64)),
        ..RawBrokerConfig::default()
    }
}

#[test]
fn broker_config_validates_runtime_mode_and_optional_webhook() {
    assert_eq!(AppMode::try_from(None).unwrap(), AppMode::Legacy);
    assert_eq!(AppMode::try_from(Some("legacy")).unwrap(), AppMode::Legacy);
    assert_eq!(AppMode::try_from(Some("broker")).unwrap(), AppMode::Broker);
    assert!(AppMode::try_from(Some("unknown")).is_err());

    assert!(matches!(
        BrokerConfig::try_from(RawBrokerConfig::default()),
        Err(ConfigError::Missing {
            name: TOKEN_SOURCES
        })
    ));
    let config = BrokerConfig::try_from(raw_config()).unwrap();
    assert_eq!(config.bind_addr, "127.0.0.1:3000".parse().unwrap());
    assert_eq!(config.database_path, PathBuf::from("spool.db"));
    assert!(config.webhook.is_none());
    assert!(
        BrokerConfig::try_from(RawBrokerConfig {
            api_token: Some("not-hex".into()),
            ..raw_config()
        })
        .is_err()
    );
    assert!(
        BrokerConfig::try_from(RawBrokerConfig {
            database_path: Some(String::new()),
            ..raw_config()
        })
        .is_err()
    );
    assert!(
        BrokerConfig::try_from(RawBrokerConfig {
            webhook_namespace: Some("demo".into()),
            ..raw_config()
        })
        .is_err()
    );

    for (wire, target) in [
        (
            "queue:exports",
            DeliveryTarget::Queue("exports".parse().unwrap()),
        ),
        (
            "subscription:work/integrations",
            DeliveryTarget::Subscription {
                topic: "work".parse().unwrap(),
                subscription: "integrations".parse().unwrap(),
            },
        ),
    ] {
        let endpoint = "http://127.0.0.1:4000/webhook";
        let config = BrokerConfig::try_from(RawBrokerConfig {
            bind_addr: Some("[::1]:4001".into()),
            database_path: Some("broker.sqlite".into()),
            webhook_namespace: Some("demo".into()),
            webhook_target: Some(wire.into()),
            webhook_url: Some(endpoint.into()),
            ..raw_config()
        })
        .unwrap();
        assert!(config.bind_addr.ip().is_loopback());
        assert_eq!(config.database_path, PathBuf::from("broker.sqlite"));
        let webhook = config.webhook.unwrap();
        assert_eq!(webhook.namespace().as_str(), "demo");
        assert_eq!(webhook.target(), &target);
        assert_eq!(webhook.endpoint().as_str(), endpoint);
    }
    for (target, url) in [
        ("topic:work", "http://127.0.0.1/webhook"),
        ("subscription:work/a/b", "http://127.0.0.1/webhook"),
        ("queue:Jobs", "http://127.0.0.1/webhook"),
        ("queue:exports", "http://user@127.0.0.1/webhook"),
    ] {
        assert!(
            BrokerConfig::try_from(RawBrokerConfig {
                webhook_namespace: Some("demo".into()),
                webhook_target: Some(target.into()),
                webhook_url: Some(url.into()),
                ..raw_config()
            })
            .is_err()
        );
    }
}

#[test]
fn network_listeners_require_broker_opt_in() {
    for address in ["127.0.0.1:3000", "[::1]:3000"] {
        let config = BrokerConfig::try_from(RawBrokerConfig {
            bind_addr: Some(address.into()),
            ..raw_config()
        })
        .unwrap();
        assert!(!config.allow_remote_bind);
        assert_eq!(config.bind_addr, address.parse().unwrap());
    }
    for address in ["0.0.0.0:3000", "[::]:3000"] {
        let raw = |allow_remote_bind: Option<&str>| RawBrokerConfig {
            bind_addr: Some(address.into()),
            allow_remote_bind: allow_remote_bind.map(str::to_owned),
            ..raw_config()
        };
        assert!(matches!(
            BrokerConfig::try_from(raw(None)),
            Err(ConfigError::Invalid {
                name: "SPOOL_BIND_ADDR",
                ..
            })
        ));
        let config = BrokerConfig::try_from(raw(Some("1"))).unwrap();
        assert!(config.allow_remote_bind);
        assert_eq!(config.bind_addr, address.parse().unwrap());
    }
    for value in ["", "0", "true", " 1"] {
        assert!(matches!(
            BrokerConfig::try_from(RawBrokerConfig {
                allow_remote_bind: Some(value.into()),
                ..raw_config()
            }),
            Err(ConfigError::Invalid {
                name: "SPOOL_ALLOW_REMOTE_BIND",
                ..
            })
        ));
    }
}

#[test]
fn bootstrap_token_requires_exactly_one_source() {
    let token = "0123456789aBcDeF".repeat(4);
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("bootstrap");
    let path = path.to_str().unwrap();
    let from_env = bootstrap_token(Some(&token), None).unwrap();
    assert_eq!(from_env.as_bytes(), token.as_bytes());
    assert_eq!(format!("{from_env:?}"), "ApiToken([REDACTED])");

    assert!(matches!(
        bootstrap_token(Some(&token), Some(path)),
        Err(ConfigError::Invalid {
            name: TOKEN_SOURCES,
            ..
        })
    ));
    assert!(matches!(
        bootstrap_token(None, None),
        Err(ConfigError::Missing {
            name: TOKEN_SOURCES
        })
    ));
    assert!(matches!(
        bootstrap_token(Some(&format!("{token}\n")), None),
        Err(ConfigError::Invalid {
            name: "SPOOL_API_TOKEN",
            ..
        })
    ));
}

#[test]
fn bootstrap_token_file_is_bounded_and_removes_one_line_ending() {
    let token = "0123456789aBcDeF".repeat(4);
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("bootstrap");
    let path = path.to_str().unwrap();

    let invalid_file = || {
        let error = bootstrap_token(None, Some(path)).unwrap_err();
        assert!(matches!(
            error,
            ConfigError::Invalid {
                name: "SPOOL_API_TOKEN_FILE",
                ..
            }
        ));
        assert!(!format!("{error:?} {error}").contains(&token));
    };
    invalid_file();

    for ending in ["", "\n", "\r\n"] {
        std::fs::write(path, format!("{token}{ending}")).unwrap();
        let config = BrokerConfig::try_from(RawBrokerConfig {
            api_token_file: Some(path.into()),
            ..RawBrokerConfig::default()
        })
        .unwrap();
        assert_eq!(config.api_token.as_bytes(), token.as_bytes());
    }

    for suffix in ["\n\n", "\r\n\r\n", "\r", " ", "\t"] {
        std::fs::write(path, format!("{token}{suffix}")).unwrap();
        invalid_file();
    }
    std::fs::write(path, []).unwrap();
    invalid_file();
    std::fs::write(path, [0xff]).unwrap();
    invalid_file();
    std::fs::write(path, "a".repeat(TOKEN_FILE_LIMIT_BYTES + 1)).unwrap();
    invalid_file();
}
