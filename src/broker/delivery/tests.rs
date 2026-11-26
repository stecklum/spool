use std::collections::HashSet;

use super::*;
use crate::broker::message::tests::{entity_name, stored_message};

fn subscription_keys() -> (DeliveryKey, DeliveryKey) {
    let (_message, message_id) = stored_message();
    let key = |subscription| {
        DeliveryKey::new(
            message_id,
            DeliveryTarget::Subscription {
                topic: entity_name("veyra.work"),
                subscription: entity_name(subscription),
            },
        )
    };

    (key("notifications"), key("integrations"))
}

#[test]
fn different_subscriptions_have_distinct_delivery_keys() {
    let (notifications, integrations) = subscription_keys();

    assert_ne!(notifications, integrations);
}

#[test]
fn subscription_deliveries_share_message_id() {
    let (notifications, integrations) = subscription_keys();

    assert_eq!(notifications.message_id(), integrations.message_id());
    assert_eq!(
        notifications.message_id(),
        &MessageId::try_from(42).unwrap()
    );
}

#[test]
fn queue_delivery_differs_from_subscription_delivery_with_same_resource_name() {
    let (_message, message_id) = stored_message();
    let queue = DeliveryKey {
        message_id,
        target: DeliveryTarget::Queue(entity_name("veyra.work")),
    };
    let subscription = DeliveryKey::new(
        message_id,
        DeliveryTarget::Subscription {
            topic: entity_name("veyra.work"),
            subscription: entity_name("notifications"),
        },
    );

    assert_ne!(queue, subscription);
    assert_ne!(queue.target(), subscription.target());
}

#[test]
fn hash_set_preserves_deliveries_for_different_subscriptions() {
    let (notifications, integrations) = subscription_keys();
    let keys: HashSet<DeliveryKey> = HashSet::from([notifications, integrations]);

    assert_eq!(keys.len(), 2);
}
