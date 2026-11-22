use super::*;

#[test]
fn destination_id_should_only_accept_valid_format() {
    let cases = [
        ("billing", true),
        ("audit_v2", true),
        ("customer-events", true),
        ("123billing", false),
        ("-billing", false),
        ("_billing", false),
        ("Billing", false),
        ("billIng", false),
        ("billing.events", false),
        ("billing events", false),
        (" billing", false),
        ("bülling", false),
    ];

    for (input, expected_valid) in cases {
        assert_eq!(
            DestinationId::try_from(input.to_owned()).is_ok(),
            expected_valid,
            "unexpected validation result for {input:?}",
        );
    }
}

#[test]
fn destination_id_should_require_between_one_and_64_bytes() {
    for (len, expected_valid) in [(0, false), (1, true), (64, true), (65, false)] {
        let input = "a".repeat(len);

        assert_eq!(
            DestinationId::try_from(input).is_ok(),
            expected_valid,
            "unexpected validation result for {len} bytes",
        );
    }
}

#[test]
fn topic_patterns_match_at_segment_boundaries() {
    for (pattern, topic, expected_match) in [
        ("*", "invoice.created", true),
        ("*", "invoice..created", false),
        ("*", "", false),
        ("invoice.created", "invoice.created", true),
        ("invoice.created", "invoice.deleted", false),
        ("invoice.created", "Invoice.created", false),
        ("invoice.*", "invoice.created", true),
        ("invoice.*", "invoice.payment.received", true),
        ("invoice.*", "invoice", false),
        ("invoice.*", "invoices.created", false),
        ("invoice.*", "Invoice.created", false),
        ("invoice.*", "invoice.", false),
        ("invoice.*", "invoice..created", false),
        ("invoice.payment.*", "invoice.payment.received", true),
        ("Invoice_2.*", "Invoice_2.Paid-v3", true),
    ] {
        let parsed = pattern.parse::<TopicPattern>().unwrap();
        assert_eq!(
            parsed.matches(topic),
            expected_match,
            "unexpected match for pattern {pattern:?} and topic {topic:?}",
        );
    }

    for pattern in [
        "",
        ".invoice",
        "invoice.",
        "invoice..created",
        "invoice.*.created",
        "invoice.pay*",
        "*.created",
        "invoice.**",
        "invoice..*",
        "invoice.created ",
        "invoice.überwiesen",
    ] {
        assert!(
            matches!(
                pattern.parse::<TopicPattern>(),
                Err(RoutingError::InvalidTopicPattern)
            ),
            "expected invalid topic pattern {pattern:?}",
        );
    }
}

const BILLING: &str = r#"
[[destinations]]
id = "billing"
url = "https://billing.example.com/events"
topics = ["invoice.*"]
"#;

#[test]
fn routing_returns_all_matching_destinations_once_in_config_order() {
    let table = RoutingTable::from_toml(
        r#"
[[destinations]]
id = "billing"
url = "https://billing.example.com/events"
topics = ["invoice.*", "invoice.created"]

[[destinations]]
id = "notifications"
url = "https://notify.example.com/events"
topics = ["user.*"]

[[destinations]]
id = "audit"
url = "https://audit.example.com/events"
topics = ["*"]
"#,
    )
    .unwrap();

    for (topic, expected_ids) in [
        ("invoice.created", &["billing", "audit"][..]),
        ("invoice.deleted", &["billing", "audit"]),
        ("user.updated", &["notifications", "audit"]),
        ("system.started", &["audit"]),
    ] {
        let actual_ids: Vec<_> = table
            .destinations_for(topic)
            .into_iter()
            .map(|destination| destination.id().as_str())
            .collect();
        assert_eq!(actual_ids, expected_ids, "unexpected routes for {topic:?}");
    }

    let billing_only = RoutingTable::from_toml(BILLING).unwrap();
    assert!(billing_only.destinations_for("user.updated").is_empty());
    assert_eq!(
        billing_only.destinations_for("invoice.created")[0]
            .url()
            .as_str(),
        "https://billing.example.com/events",
    );
}

#[test]
fn routing_rejects_invalid_configuration() {
    for (name, content) in [
        ("duplicate ID", format!("{BILLING}\n{BILLING}")),
        ("invalid ID", BILLING.replace("\"billing\"", "\"Billing\"")),
        (
            "invalid URL",
            BILLING.replace("https://billing.example.com/events", "not-a-url"),
        ),
        ("FTP URL", BILLING.replace("https://", "ftp://")),
        (
            "URL without host",
            BILLING.replace("https://billing.example.com/events", "https://"),
        ),
        (
            "URL with credentials",
            BILLING.replace("https://", "https://user:must-not-appear@"),
        ),
        ("empty filters", BILLING.replace("[\"invoice.*\"]", "[]")),
        (
            "unsupported wildcard",
            BILLING.replace("invoice.*", "invoice.*.created"),
        ),
        (
            "unknown destination field",
            format!("{BILLING}\nunknown = true"),
        ),
        ("unknown root field", format!("unknown = true\n{BILLING}")),
        ("no destinations", "destinations = []".to_owned()),
        ("empty file", String::new()),
        (
            "malformed TOML",
            BILLING.replace(
                "https://billing.example.com/events\"",
                "https://user:must-not-appear@billing.example.com/events",
            ),
        ),
    ] {
        let error = RoutingTable::from_toml(&content)
            .err()
            .unwrap_or_else(|| panic!("accepted invalid routing config: {name}"));
        assert!(
            !format!("{error} {error:?}").contains("must-not-appear"),
            "{name} exposed URL credentials",
        );
    }
}
