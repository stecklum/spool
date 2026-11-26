use std::{num::NonZeroU64, time::SystemTime};

use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};

use crate::broker::{
    delivery::{DeliveryId, DeliveryTarget, Lease, LeaseToken, LeasedDelivery},
    message::{EntityName, PublishTarget},
    resource::{EntityKey, SubscriptionKey},
};

use super::{
    SqliteMessageStore, StoreError, get_message_on, message_id_from_sql,
    resources::{entity_exists_on, subscription_exists_on},
    system_time_to_unix_ms, unix_ms_to_system_time,
};

#[cfg(test)]
mod tests;

const LEASE_DURATION_MS: i64 = 30_000;
const SELECT_AVAILABLE_QUEUE: &str = include_str!("scripts/select_available_queue_delivery.sql");
const SELECT_AVAILABLE_SUBSCRIPTION: &str =
    include_str!("scripts/select_available_subscription_delivery.sql");
const RESERVE_DELIVERY: &str = include_str!("scripts/reserve_delivery.sql");
const COMPLETE_DELIVERY: &str = include_str!("scripts/complete_delivery.sql");
const RENEW_DELIVERY: &str = include_str!("scripts/renew_delivery.sql");
const ABANDON_DELIVERY: &str = include_str!("scripts/abandon_delivery.sql");
const RECOVER_EXPIRED_QUEUE: &str = include_str!("scripts/recover_expired_queue.sql");
const RECOVER_EXPIRED_SUBSCRIPTION: &str = include_str!("scripts/recover_expired_subscription.sql");

impl SqliteMessageStore {
    pub(crate) fn complete(
        &mut self,
        namespace: &EntityName,
        id: DeliveryId,
        token: LeaseToken,
    ) -> Result<(), StoreError> {
        self.complete_with_clock(namespace, id, token, SystemTime::now)
    }

    fn complete_with_clock(
        &mut self,
        namespace: &EntityName,
        id: DeliveryId,
        token: LeaseToken,
        now: impl FnOnce() -> SystemTime,
    ) -> Result<(), StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::Complete)?;
        let now_ms = system_time_to_unix_ms(now())?;
        let id = delivery_id_to_sql(id).map_err(StoreError::Complete)?;
        let token_bytes: &[u8] = token.as_bytes();
        let affected = tx
            .execute(
                COMPLETE_DELIVERY,
                params![now_ms, namespace.as_str(), id, token_bytes],
            )
            .map_err(StoreError::Complete)?;
        match affected {
            0 => Err(StoreError::LeaseLost),
            1 => tx.commit().map_err(StoreError::Complete),
            _ => Err(StoreError::invalid_stored_data("deliveries.complete", None)),
        }
    }

    pub(crate) fn renew(
        &mut self,
        namespace: &EntityName,
        id: DeliveryId,
        token: LeaseToken,
    ) -> Result<Lease, StoreError> {
        self.renew_with_clock(namespace, id, token, SystemTime::now)
    }

    fn renew_with_clock(
        &mut self,
        namespace: &EntityName,
        id: DeliveryId,
        token: LeaseToken,
        now: impl FnOnce() -> SystemTime,
    ) -> Result<Lease, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::Renew)?;

        let now_ms = system_time_to_unix_ms(now())?;
        let minimum_expiration = now_ms
            .checked_add(LEASE_DURATION_MS)
            .ok_or(StoreError::TimestampOutOfRange)?;
        let id = delivery_id_to_sql(id).map_err(StoreError::Renew)?;

        let expires_at_ms = tx
            .query_row(
                RENEW_DELIVERY,
                params![
                    minimum_expiration,
                    namespace.as_str(),
                    id,
                    token.as_bytes().as_slice(),
                    now_ms
                ],
                |row| row.get(0),
            )
            .optional()
            .map_err(StoreError::Renew)?
            .ok_or(StoreError::LeaseLost)?;

        let lease = Lease::new(token, unix_ms_to_system_time(expires_at_ms)?);

        tx.commit().map_err(StoreError::Renew)?;
        Ok(lease)
    }

    pub(crate) fn abandon(
        &mut self,
        namespace: &EntityName,
        id: DeliveryId,
        token: LeaseToken,
    ) -> Result<(), StoreError> {
        self.abandon_with_clock(namespace, id, token, SystemTime::now)
    }

    fn abandon_with_clock(
        &mut self,
        namespace: &EntityName,
        id: DeliveryId,
        token: LeaseToken,
        now: impl FnOnce() -> SystemTime,
    ) -> Result<(), StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::Abandon)?;

        let now_ms = system_time_to_unix_ms(now())?;
        let id = delivery_id_to_sql(id).map_err(StoreError::Abandon)?;
        let affected = tx
            .execute(
                ABANDON_DELIVERY,
                params![now_ms, namespace.as_str(), id, token.as_bytes().as_slice()],
            )
            .map_err(StoreError::Abandon)?;

        match affected {
            0 => Err(StoreError::LeaseLost),
            1 => tx.commit().map_err(StoreError::Abandon),
            _ => Err(StoreError::invalid_stored_data("deliveries.abandon", None)),
        }
    }

    pub(crate) fn receive(
        &mut self,
        namespace: &EntityName,
        target: &DeliveryTarget,
    ) -> Result<Option<LeasedDelivery>, StoreError> {
        self.receive_with_clock(namespace, target, SystemTime::now)
    }

    fn receive_with_clock(
        &mut self,
        namespace: &EntityName,
        target: &DeliveryTarget,
        now: impl FnOnce() -> SystemTime,
    ) -> Result<Option<LeasedDelivery>, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::Receive)?;
        let now_ms = system_time_to_unix_ms(now())?;
        require_delivery_target(&tx, namespace, target)?;
        recover_expired_on(&tx, namespace, target, now_ms)?;
        let delivery = next_available(&tx, namespace, target, now_ms)?
            .map(|candidate| reserve_delivery(&tx, namespace, target, candidate, now_ms))
            .transpose()?;
        tx.commit().map_err(StoreError::Receive)?;
        Ok(delivery)
    }
}

struct ReceiveCandidate {
    id: i64,
    message_id: i64,
    attempt_count: i64,
}

impl ReceiveCandidate {
    fn from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            id: row.get(0)?,
            message_id: row.get(1)?,
            attempt_count: row.get(2)?,
        })
    }
}

fn require_delivery_target(
    connection: &Connection,
    namespace: &EntityName,
    target: &DeliveryTarget,
) -> Result<(), StoreError> {
    let exists = match target {
        DeliveryTarget::Queue(queue) => {
            let key = EntityKey::new(namespace.clone(), PublishTarget::Queue(queue.clone()));
            entity_exists_on(connection, &key)?
        }
        DeliveryTarget::Subscription {
            topic,
            subscription,
        } => {
            let key = SubscriptionKey::new(namespace.clone(), topic.clone(), subscription.clone());
            subscription_exists_on(connection, &key)?
        }
    };
    if exists {
        Ok(())
    } else {
        Err(StoreError::TargetNotFound)
    }
}

fn recover_expired_on(
    tx: &Transaction<'_>,
    namespace: &EntityName,
    target: &DeliveryTarget,
    now_ms: i64,
) -> Result<usize, StoreError> {
    let affected = match target {
        DeliveryTarget::Queue(queue) => tx.execute(
            RECOVER_EXPIRED_QUEUE,
            params![namespace.as_str(), queue.as_str(), now_ms],
        ),
        DeliveryTarget::Subscription {
            topic,
            subscription,
        } => tx.execute(
            RECOVER_EXPIRED_SUBSCRIPTION,
            params![
                namespace.as_str(),
                topic.as_str(),
                subscription.as_str(),
                now_ms
            ],
        ),
    };
    affected.map_err(StoreError::Receive)
}

fn next_available(
    tx: &Transaction<'_>,
    namespace: &EntityName,
    target: &DeliveryTarget,
    now_ms: i64,
) -> Result<Option<ReceiveCandidate>, StoreError> {
    let candidate = match target {
        DeliveryTarget::Queue(queue) => tx.query_row(
            SELECT_AVAILABLE_QUEUE,
            params![namespace.as_str(), queue.as_str(), now_ms],
            ReceiveCandidate::from_row,
        ),
        DeliveryTarget::Subscription {
            topic,
            subscription,
        } => tx.query_row(
            SELECT_AVAILABLE_SUBSCRIPTION,
            params![
                namespace.as_str(),
                topic.as_str(),
                subscription.as_str(),
                now_ms
            ],
            ReceiveCandidate::from_row,
        ),
    };
    candidate.optional().map_err(StoreError::Receive)
}

fn reserve_delivery(
    tx: &Transaction<'_>,
    namespace: &EntityName,
    target: &DeliveryTarget,
    candidate: ReceiveCandidate,
    now_ms: i64,
) -> Result<LeasedDelivery, StoreError> {
    let id = delivery_id_from_sql(candidate.id)?;
    let message_id = message_id_from_sql(candidate.message_id)
        .map_err(|error| StoreError::invalid_stored_data("deliveries.message_id", Some(error)))?;
    let invalid_attempt = || StoreError::invalid_stored_data("deliveries.attempt_count", None);
    let next_attempt = candidate
        .attempt_count
        .checked_add(1)
        .ok_or_else(invalid_attempt)?;
    let attempt_count = u64::try_from(next_attempt)
        .ok()
        .and_then(NonZeroU64::new)
        .ok_or_else(invalid_attempt)?;
    let expires_at_ms = now_ms
        .checked_add(LEASE_DURATION_MS)
        .ok_or(StoreError::TimestampOutOfRange)?;
    let lease = Lease::new(
        LeaseToken::generate(),
        unix_ms_to_system_time(expires_at_ms)?,
    );
    let token = lease.token();
    let token_bytes: &[u8] = token.as_bytes();
    let affected = tx
        .execute(
            RESERVE_DELIVERY,
            params![
                token_bytes,
                expires_at_ms,
                next_attempt,
                namespace.as_str(),
                candidate.id,
                now_ms
            ],
        )
        .map_err(StoreError::Receive)?;
    if affected != 1 {
        return Err(StoreError::invalid_stored_data(
            "deliveries.reservation",
            None,
        ));
    }

    let message = get_message_on(tx, namespace, message_id)?
        .ok_or_else(|| StoreError::invalid_stored_data("deliveries.message_id", None))?;
    let target_matches = match (target, message.message().target()) {
        (DeliveryTarget::Queue(queue), PublishTarget::Queue(name)) => queue == name,
        (DeliveryTarget::Subscription { topic, .. }, PublishTarget::Topic(name)) => topic == name,
        _ => false,
    };
    if !target_matches {
        return Err(StoreError::invalid_stored_data("deliveries.target", None));
    }

    Ok(LeasedDelivery::new(
        id,
        namespace.clone(),
        target.clone(),
        message,
        lease,
        attempt_count,
    ))
}

fn delivery_id_from_sql(id: i64) -> Result<DeliveryId, StoreError> {
    u64::try_from(id)
        .ok()
        .and_then(|id| DeliveryId::try_from(id).ok())
        .ok_or_else(|| StoreError::invalid_stored_data("deliveries.id", None))
}

fn delivery_id_to_sql(id: DeliveryId) -> rusqlite::Result<i64> {
    i64::try_from(id.as_u64())
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
}
