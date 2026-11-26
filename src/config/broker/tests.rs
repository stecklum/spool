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
            name: "SPOOL_API_TOKEN"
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
            bind_addr: Some("0.0.0.0:3000".into()),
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
