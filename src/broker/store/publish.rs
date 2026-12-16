#[cfg(test)]
use crate::broker::crash_support::{CrashPoint, checkpoint};

use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};

use crate::broker::{
    delivery::DeliveryTarget,
    message::{EntityName, NewMessage, PublishTarget},
    publish::{PublishOutcome, PublishReceipt},
    resource::EntityKey,
};

use super::{
    InsertedMessage, SqliteMessageStore, StoreError, get_message_on, insert_message_on,
    message_id_from_sql, message_id_to_sql,
    namespaces::require_namespace,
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
        self.publish_transaction(namespace, message, None)
    }

    #[cfg(all(unix, feature = "amqp"))]
    pub(super) fn publish_with_receipt(
        &mut self,
        identity: &crate::broker::security::authorization::ApplicationIdentity,
        message: NewMessage,
        receipt_id: uuid::Uuid,
    ) -> Result<PublishOutcome, StoreError> {
        self.publish_transaction(identity.namespace(), message, Some((identity, receipt_id)))
    }

    fn publish_transaction(
        &mut self,
        namespace: &EntityName,
        message: NewMessage,
        receipt: Option<(
            &crate::broker::security::authorization::ApplicationIdentity,
            uuid::Uuid,
        )>,
    ) -> Result<PublishOutcome, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::Publish)?;
        let outcome = publish_on(&tx, namespace, &message)?;
        if let Some((identity, receipt_id)) = receipt {
            super::receipts::save(&tx, identity, message.target(), receipt_id, &outcome)?;
        }
        #[cfg(test)]
        checkpoint(CrashPoint::BeforePublishCommit);
        tx.commit().map_err(StoreError::Publish)?;
        #[cfg(test)]
        checkpoint(CrashPoint::AfterPublishCommit);
        self.record_publish(&outcome);
        Ok(outcome)
    }

    #[cfg(test)]
    pub(super) fn publish_group<'a>(
        &mut self,
        requests: impl ExactSizeIterator<Item = (&'a EntityName, &'a NewMessage)>,
    ) -> Result<Vec<Result<PublishOutcome, StoreError>>, StoreError> {
        let mut tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::Publish)?;
        let mut outcomes = Vec::with_capacity(requests.len());
        for (namespace, message) in requests {
            let mut savepoint = tx.savepoint().map_err(StoreError::Publish)?;
            let result = match publish_on(&savepoint, namespace, message) {
                Ok(outcome) => Ok(outcome),
                Err(
                    error @ (StoreError::NamespaceNotFound
                    | StoreError::TargetNotFound
                    | StoreError::NoMatchingSubscriptions
                    | StoreError::DeduplicationConflict
                    | StoreError::InvalidSchedule),
                ) => {
                    savepoint.rollback().map_err(StoreError::Publish)?;
                    Err(error)
                }
                Err(error) => return Err(error),
            };
            savepoint.commit().map_err(StoreError::Publish)?;
            outcomes.push(result);
            if outcomes.len() == 1 {
                checkpoint(CrashPoint::AfterFirstGroupSavepoint);
            }
        }
        tx.commit().map_err(StoreError::Publish)?;
        checkpoint(CrashPoint::AfterGroupCommit);
        for outcome in outcomes.iter().flatten() {
            self.record_publish(outcome);
        }
        Ok(outcomes)
    }

    pub(super) fn record_publish(&self, outcome: &PublishOutcome) {
        match outcome {
            PublishOutcome::Created(receipt) => {
                self.metrics.messages_created.add(1, &[]);
                self.metrics
                    .deliveries_created
                    .add(receipt.delivery_count() as u64, &[]);
            }
            PublishOutcome::Existing(_) => self.metrics.messages_deduplicated.add(1, &[]),
        }
    }
}

/// Run the publish writes under the caller's immediate transaction or savepoint.
fn publish_on(
    connection: &Connection,
    namespace: &EntityName,
    message: &NewMessage,
) -> Result<PublishOutcome, StoreError> {
    require_namespace(connection, namespace)?;
    let key = message.metadata().deduplication_key().as_deref();
    if let Some(key) = key
        && let Some(receipt) = existing_receipt(connection, namespace, message, key)?
    {
        return Ok(PublishOutcome::Existing(receipt));
    }

    let targets = delivery_targets(connection, namespace, message)?;
    let inserted = insert_message_on(connection, namespace, message)?;
    #[cfg(test)]
    checkpoint(CrashPoint::AfterMessageInsert);
    insert_deliveries(connection, namespace, &inserted, &targets)?;
    if let Some(key) = key {
        connection
            .execute(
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
    Ok(PublishOutcome::Created(PublishReceipt::new(
        inserted.id,
        inserted.accepted_at,
        targets.len(),
    )))
}

fn existing_receipt(
    connection: &Connection,
    namespace: &EntityName,
    incoming: &NewMessage,
    key: &str,
) -> Result<Option<PublishReceipt>, StoreError> {
    let target = incoming.target();
    let sql_id: Option<i64> = connection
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
    let stored = get_message_on(connection, namespace, id)?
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

    let count: i64 = connection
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
        && original.ordering_key() == incoming.ordering_key()
        && original.ttl() == incoming.ttl()
        && original.scheduled_at_unix_ms() == incoming.scheduled_at_unix_ms()
        && original.metadata().headers() == incoming.metadata().headers()
        && original.metadata().correlation_id() == incoming.metadata().correlation_id()
}

fn delivery_targets(
    connection: &Connection,
    namespace: &EntityName,
    message: &NewMessage,
) -> Result<Vec<DeliveryTarget>, StoreError> {
    match message.target() {
        PublishTarget::Queue(name) => {
            let key = EntityKey::new(namespace.clone(), message.target().clone());
            if !entity_exists_on(connection, &key)? {
                return Err(StoreError::TargetNotFound);
            }
            Ok(vec![DeliveryTarget::Queue(name.clone())])
        }
        PublishTarget::Topic(topic) => {
            let subscriptions =
                load_subscriptions(connection, namespace, topic).map_err(|error| match error {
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

pub(super) fn insert_deliveries(
    connection: &Connection,
    namespace: &EntityName,
    inserted: &InsertedMessage,
    targets: &[DeliveryTarget],
) -> Result<(), StoreError> {
    let id = message_id_to_sql(inserted.id)?;
    let mut statement = connection
        .prepare_cached(INSERT_DELIVERY)
        .map_err(StoreError::Publish)?;
    #[cfg(test)]
    let mut first = true;
    for target in targets {
        let (kind, name, subscription) = super::delivery_target_params(target);
        let accepted_at_ms = super::system_time_to_unix_ms(inserted.accepted_at)?;
        let offset =
            super::delivery_pause::offset_at(connection, namespace, target, accepted_at_ms)?;
        let inserted_count = statement
            .execute(params![
                namespace.as_str(),
                id,
                kind,
                name,
                subscription,
                inserted.available_at_unix_ms - offset,
                inserted.expires_at_unix_ms.map(|expiry| expiry - offset),
                offset,
                inserted.ordering_key.as_deref(),
            ])
            .map_err(StoreError::Publish)?;
        if inserted_count != 1 {
            return Err(StoreError::invalid_stored_data("retry_policies", None));
        }
        #[cfg(test)]
        if std::mem::take(&mut first) {
            checkpoint(CrashPoint::AfterFirstDeliveryInsert);
        }
    }
    Ok(())
}
