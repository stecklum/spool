use crate::broker::security::ApiKeyId;

use super::*;

const CONFIG: &str = r#"
[[applications]]
namespace = "demo"
application = "producer"
publish = ["queue:exports", "topic:transactions"]

[[applications]]
namespace = "demo"
application = "worker"
consume = ["queue:exports", "subscription:transactions/audit"]

[[applications]]
namespace = "other"
application = "producer"
publish = ["queue:exports"]
"#;

#[test]
fn webhook_lease_owner_is_stable() {
    let target = DeliveryTarget::Queue("jobs".parse().unwrap());
    let access = ConsumerAccess::for_webhook(&"demo".parse().unwrap(), &target);
    assert_eq!(
        access.lease_owner(),
        Some("spool-internal-webhook-45b3ff09b712518503af02dee24f118c41c11e00")
    );
}

#[test]
fn authorization_policy_enforces_explicit_resource_permissions() {
    let key_principal = |namespace: &str, application: &str| {
        Principal::ApiKey(ApiKeyIdentity {
            namespace: namespace.parse().unwrap(),
            application: application.parse().unwrap(),
            key_id: ApiKeyId::try_from_wire("AAAAAAAAAAAAAAAAAAAAAA").unwrap(),
            expires_at: None,
        })
    };
    let bootstrap = Principal::Bootstrap;
    let producer = key_principal("demo", "producer");
    let worker = key_principal("demo", "worker");
    let oauth_worker = Principal::OAuth2(OAuth2Identity {
        issuer: "https://issuer.example.test".into(),
        subject: "account-1".into(),
        client_id: "oauth-worker".into(),
        namespace: "demo".parse().unwrap(),
        application: "worker".parse().unwrap(),
    });
    let unknown = key_principal("demo", "unregistered");
    let other_producer = key_principal("other", "producer");
    let demo = "demo".parse().unwrap();
    let other = "other".parse().unwrap();
    let publish_queue = PublishTarget::Queue("exports".parse().unwrap());
    let consume_queue = DeliveryTarget::Queue("exports".parse().unwrap());
    assert!(bootstrap.application_identity().is_none());
    assert_eq!(
        worker.application_identity(),
        oauth_worker.application_identity()
    );

    let empty = AuthorizationPolicy::default();
    assert_eq!(
        empty.authorize_publish(&bootstrap, &demo, &publish_queue),
        Ok(())
    );
    assert_eq!(
        empty.authorize_consume(&bootstrap, &demo, &consume_queue),
        Ok(())
    );
    assert_eq!(
        empty.authorize_publish(&producer, &demo, &publish_queue),
        Err(AuthorizationError)
    );
    assert_eq!(
        empty.authorize_consume(&worker, &demo, &consume_queue),
        Err(AuthorizationError)
    );

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("authorization.toml");
    assert!(AuthorizationPolicy::load(Path::new("")).is_err());
    assert!(AuthorizationPolicy::load(&path).is_err());
    std::fs::write(&path, CONFIG).unwrap();
    let policy = AuthorizationPolicy::load(&path).unwrap();
    let mut namespaces = policy
        .namespaces()
        .map(EntityName::as_str)
        .collect::<Vec<_>>();
    namespaces.sort_unstable();
    namespaces.dedup();
    assert_eq!(namespaces, ["demo", "other"]);

    for (principal, namespace, target, allowed) in [
        (&producer, &demo, "queue:exports", true),
        (&producer, &demo, "topic:transactions", true),
        (&producer, &demo, "topic:exports", false),
        (&producer, &demo, "queue:transactions", false),
        (&producer, &other, "queue:exports", false),
        (&other_producer, &other, "queue:exports", true),
        (&worker, &demo, "queue:exports", false),
        (&oauth_worker, &demo, "queue:exports", false),
        (&unknown, &demo, "queue:exports", false),
    ] {
        let target = parse_publish_target(target).unwrap();
        assert_eq!(
            policy
                .authorize_publish(principal, namespace, &target)
                .is_ok(),
            allowed
        );
    }

    for (principal, namespace, target, allowed) in [
        (&worker, &demo, "queue:exports", true),
        (&worker, &demo, "subscription:transactions/audit", true),
        (
            &worker,
            &demo,
            "subscription:transactions/notifications",
            false,
        ),
        (&worker, &demo, "subscription:other/audit", false),
        (&worker, &other, "queue:exports", false),
        (&producer, &demo, "queue:exports", false),
        (&producer, &demo, "subscription:transactions/audit", false),
        (&unknown, &demo, "queue:exports", false),
    ] {
        let target = DeliveryTarget::parse_reference(target).unwrap();
        let result = policy.authorize_consume(principal, namespace, &target);
        assert_eq!(result.is_ok(), allowed);
        if principal == &worker {
            assert_eq!(
                policy.authorize_consume(&oauth_worker, namespace, &target),
                result
            );
        }
    }

    for input in [
        CONFIG.repeat(2),
        format!("unknown = true\n{CONFIG}"),
        format!("{CONFIG}\nunknown = true"),
        CONFIG.replace("topic:transactions", "queue:exports"),
        CONFIG.replace("subscription:transactions/audit", "queue:exports"),
        CONFIG.replace("queue:exports", "queue:*"),
        CONFIG.replace("topic:transactions", "subscription:transactions/audit"),
        CONFIG.replace("subscription:transactions/audit", "topic:transactions"),
        CONFIG.replace(
            "subscription:transactions/audit",
            "subscription:transactions/audit/extra",
        ),
        CONFIG.replace("namespace = \"demo\"", "namespace = \"Invalid\""),
        CONFIG.replace("application = \"worker\"", "application = \"bad..worker\""),
        "applications = [".into(),
    ] {
        assert!(AuthorizationPolicy::parse(input.as_bytes()).is_err());
    }
    assert!(AuthorizationPolicy::parse(&[0xff]).is_err());

    let applications = (0..257)
        .map(|index| {
            format!("[[applications]]\nnamespace = \"demo\"\napplication = \"app-{index}\"\n")
        })
        .collect::<Vec<_>>();
    assert!(AuthorizationPolicy::parse(applications[..256].concat().as_bytes()).is_ok());
    assert!(AuthorizationPolicy::parse(applications.concat().as_bytes()).is_err());

    for operation in ["publish", "consume"] {
        let targets = (0..65)
            .map(|i| format!("\"queue:job-{i}\""))
            .collect::<Vec<_>>();
        for (count, allowed) in [(64, true), (65, false)] {
            let config = format!(
                "[[applications]]\nnamespace = \"demo\"\napplication = \"worker\"\n{operation} = [{}]",
                targets[..count].join(",")
            );
            assert_eq!(
                AuthorizationPolicy::parse(config.as_bytes()).is_ok(),
                allowed
            );
        }
    }

    let mut large = format!("{CONFIG}\n#");
    large.extend(std::iter::repeat_n('x', 128 * 1024 - large.len()));
    std::fs::write(&path, &large).unwrap();
    assert!(AuthorizationPolicy::load(&path).is_ok());
    large.push('x');
    std::fs::write(&path, &large).unwrap();
    assert!(AuthorizationPolicy::load(&path).is_err());
}
