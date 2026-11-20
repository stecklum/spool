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
            Err(error) => failures.push(format!("{case}: valid configuration rejected: {error}")),
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
