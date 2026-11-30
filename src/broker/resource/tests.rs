use crate::broker::store::{SqliteMessageStore, StoreError};

use super::*;

#[test]
fn subscriptions_preserve_filters_and_match_subjects() {
    let namespace: EntityName = "veyra".parse().unwrap();
    let topic: EntityName = "work".parse().unwrap();
    let key = SubscriptionKey::new(
        namespace.clone(),
        topic.clone(),
        "integrations".parse().unwrap(),
    );
    for (patterns, error) in [
        (vec![], ResourceError::NoFilters),
        (
            (0..33).map(|index| format!("work.{index}")).collect(),
            ResourceError::TooManyFilters,
        ),
        (vec!["a".repeat(129)], ResourceError::FilterTooLong),
        (
            vec!["work.*.completed".into()],
            ResourceError::InvalidFilter,
        ),
        (
            vec!["work.*".into(), "work.*".into()],
            ResourceError::DuplicateFilter,
        ),
    ] {
        assert_eq!(
            SubscriptionDefinition::try_new(key.clone(), patterns),
            Err(error)
        );
    }
    SubscriptionDefinition::try_new(key.clone(), vec!["a".repeat(128)]).unwrap();
    SubscriptionDefinition::try_new(
        key.clone(),
        (0..32).map(|index| format!("work.{index}")).collect(),
    )
    .unwrap();

    let definition =
        SubscriptionDefinition::try_new(key, vec!["work.*".into(), "work.check_requested".into()])
            .unwrap();
    assert!(definition.matches_subject(&"work.check_requested".parse().unwrap()));
    assert!(!definition.matches_subject(&"Work.check_requested".parse().unwrap()));
    assert!(!definition.matches_subject(&"work".parse().unwrap()));
    for expression in ["*", "work.completed", "work.*"] {
        let pattern: TopicPattern = expression.parse().unwrap();
        assert_eq!(pattern.to_string(), expression);
        assert_eq!(
            pattern.to_string().parse::<TopicPattern>().unwrap(),
            pattern
        );
    }

    let make_definition = |name: &str, patterns: &[&str]| {
        let key = SubscriptionKey::new(namespace.clone(), topic.clone(), name.parse().unwrap());
        SubscriptionDefinition::try_new(
            key,
            patterns.iter().map(|pattern| (*pattern).into()).collect(),
        )
        .unwrap()
    };
    let notifications =
        make_definition("notifications", &["work.check_requested", "work.completed"]);
    let integrations = definition;
    let audit = make_definition("audit", &["*"]);
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("spool.db");
    let mut store = SqliteMessageStore::open(&path).unwrap();
    store.create_namespace(&namespace).unwrap();
    store
        .create_entity(&EntityKey::new(
            namespace.clone(),
            PublishTarget::Topic(topic.clone()),
        ))
        .unwrap();
    for definition in [&notifications, &integrations, &audit] {
        store.create_subscription(definition).unwrap();
    }
    assert!(matches!(
        store.create_subscription(&make_definition("integrations", &["goal.*"])),
        Err(StoreError::ResourceAlreadyExists)
    ));
    drop(store);

    let mut store = SqliteMessageStore::open(&path).unwrap();
    let loaded = store.list_subscriptions(&namespace, &topic).unwrap();
    assert_eq!(loaded, [audit, integrations, notifications]);
    for (subject, expected) in [
        (
            "work.check_requested",
            &["audit", "integrations", "notifications"][..],
        ),
        (
            "work.completed",
            &["audit", "integrations", "notifications"][..],
        ),
        ("work.created", &["audit", "integrations"][..]),
        ("goal.created", &["audit"][..]),
        ("work", &["audit"][..]),
    ] {
        let subject = subject.parse().unwrap();
        let matching: Vec<_> = loaded
            .iter()
            .filter(|definition| definition.matches_subject(&subject))
            .map(|definition| definition.key().subscription().as_str())
            .collect();
        assert_eq!(matching, expected);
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
                Err(ResourceError::InvalidFilter)
            ),
            "expected invalid topic pattern {pattern:?}",
        );
    }
}
