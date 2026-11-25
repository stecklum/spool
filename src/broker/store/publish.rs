use rusqlite::{OptionalExtension, Transaction, TransactionBehavior, params};

use crate::broker::{
    delivery::DeliveryTarget,
    message::{EntityName, NewMessage, PublishTarget},
    publish::{PublishOutcome, PublishReceipt},
    resource::EntityKey,
};

use super::{
    InsertedMessage, SqliteMessageStore, StoreError, get_message_on, insert_message_on,
    message_id_from_sql, message_id_to_sql,
    resources::{entity_exists_on, load_subscriptions},
};

#[cfg(test)]
mod tests;

const INSERT_DELIVERY: &str = include_str!("scripts/insert_delivery.sql");
const FIND_DEDUPLICATION: &str = include_str!("scripts/find_publish_deduplication.sql");
const INSERT_DEDUPLICATION: &str = include_str!("scripts/insert_publish_deduplication.sql");
const COUNT_DELIVERIES: &str = include_str!("scripts/count_publish_deliveries.sql");

impl SqliteMessageStore {
    pub(crate) fn publish(
        &mut self,
        namespace: &EntityName,
        message: NewMessage,
    ) -> Result<PublishOutcome, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::Publish)?;
        let key = message.metadata().deduplication_key().as_deref();
        if let Some(key) = key
            && let Some(receipt) = existing_receipt(&tx, namespace, &message, key)?
        {
            tx.commit().map_err(StoreError::Publish)?;
            return Ok(PublishOutcome::Existing(receipt));
        }

        let targets = delivery_targets(&tx, namespace, &message)?;
        let inserted = insert_message_on(&tx, namespace, &message)?;
        insert_deliveries(&tx, namespace, &inserted, &targets)?;
        if let Some(key) = key {
            tx.execute(
                INSERT_DEDUPLICATION,
                params![
                    namespace.as_str(),
                    message.target().kind(),
                    message.target().entity_name(),
                    key,
                    message_id_to_sql(inserted.id)?,
                ],
            )
            .map_err(StoreError::Publish)?;
        }
        let receipt = PublishReceipt::new(inserted.id, inserted.accepted_at, targets.len());
        tx.commit().map_err(StoreError::Publish)?;
        Ok(PublishOutcome::Created(receipt))
    }
}

fn existing_receipt(
    tx: &Transaction<'_>,
    namespace: &EntityName,
    incoming: &NewMessage,
    key: &str,
) -> Result<Option<PublishReceipt>, StoreError> {
    let target = incoming.target();
    let sql_id: Option<i64> = tx
        .query_row(
            FIND_DEDUPLICATION,
            params![namespace.as_str(), target.kind(), target.entity_name(), key],
            |row| row.get(0),
        )
        .optional()
        .map_err(StoreError::Publish)?;
    let Some(sql_id) = sql_id else {
        return Ok(None);
    };
    let id = message_id_from_sql(sql_id).map_err(|error| {
        StoreError::invalid_stored_data("publish_deduplication.message_id", Some(error))
    })?;
    let stored = get_message_on(tx, namespace, id)?
        .ok_or_else(|| StoreError::invalid_stored_data("publish_deduplication.message_id", None))?;
    let original = stored.message();
    if original.target() != target
        || original.metadata().deduplication_key().as_deref() != Some(key)
    {
        return Err(StoreError::invalid_stored_data(
            "publish_deduplication.scope",
            None,
        ));
    }

    let count: i64 = tx
        .query_row(
            COUNT_DELIVERIES,
            params![namespace.as_str(), sql_id],
            |row| row.get(0),
        )
        .map_err(StoreError::Publish)?;
    let count = usize::try_from(count)
        .ok()
        .filter(|count| *count > 0)
        .ok_or_else(|| {
            StoreError::invalid_stored_data("publish_deduplication.delivery_count", None)
        })?;
    if !has_same_content(original, incoming) {
        return Err(StoreError::DeduplicationConflict);
    }

    Ok(Some(PublishReceipt::new(id, stored.accepted_at(), count)))
}

fn has_same_content(original: &NewMessage, incoming: &NewMessage) -> bool {
    original.subject() == incoming.subject()
        && original.content_type() == incoming.content_type()
        && original.payload() == incoming.payload()
        && original.metadata().headers() == incoming.metadata().headers()
        && original.metadata().correlation_id() == incoming.metadata().correlation_id()
}

fn delivery_targets(
    tx: &Transaction<'_>,
    namespace: &EntityName,
    message: &NewMessage,
) -> Result<Vec<DeliveryTarget>, StoreError> {
    match message.target() {
        PublishTarget::Queue(name) => {
            let key = EntityKey::new(namespace.clone(), message.target().clone());
            if !entity_exists_on(tx, &key)? {
                return Err(StoreError::TargetNotFound);
            }
            Ok(vec![DeliveryTarget::Queue(name.clone())])
        }
        PublishTarget::Topic(topic) => {
            let subscriptions =
                load_subscriptions(tx, namespace, topic).map_err(|error| match error {
                    StoreError::TopicNotFound => StoreError::TargetNotFound,
                    error => error,
                })?;
            let targets: Vec<_> = subscriptions
                .iter()
                .filter(|definition| definition.matches_subject(message.subject()))
                .map(|definition| DeliveryTarget::Subscription {
                    topic: topic.clone(),
                    subscription: definition.key().subscription().clone(),
                })
                .collect();
            if targets.is_empty() {
                return Err(StoreError::NoMatchingSubscriptions);
            }
            Ok(targets)
        }
    }
}

fn insert_deliveries(
    tx: &Transaction<'_>,
    namespace: &EntityName,
    inserted: &InsertedMessage,
    targets: &[DeliveryTarget],
) -> Result<(), StoreError> {
    let id = message_id_to_sql(inserted.id)?;
    let mut statement = tx.prepare(INSERT_DELIVERY).map_err(StoreError::Publish)?;
    for target in targets {
        let (kind, name, subscription) = match target {
            DeliveryTarget::Queue(queue) => ("queue", queue.as_str(), None),
            DeliveryTarget::Subscription {
                topic,
                subscription,
            } => ("topic", topic.as_str(), Some(subscription.as_str())),
        };
        statement
            .execute(params![
                namespace.as_str(),
                id,
                kind,
                name,
                subscription,
                inserted.accepted_at_unix_ms
            ])
            .map_err(StoreError::Publish)?;
    }
    Ok(())
}
