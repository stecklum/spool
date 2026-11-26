use std::{num::NonZeroU64, time::SystemTime};

use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};

use crate::broker::{
    delivery::{DeliveryId, DeliveryTarget, Lease, LeaseToken, LeasedDelivery},
    message::{EntityName, PublishTarget},
    resource::{EntityKey, SubscriptionKey},
    retry::MAX_ATTEMPTS,
};

use super::{
    ReceiveBatchResult, SqliteMessageStore, StoreError, delivery_id_from_sql,
    delivery_target_params, get_delivery_message_on,
    recovery::{abandon_on, dead_letter_exhausted_on, expire_deliveries_on, recover_expired_on},
    resources::{entity_exists_on, subscription_exists_on},
    system_time_to_unix_ms, unix_ms_to_system_time,
};

#[cfg(test)]
mod tests;

const LEASE_DURATION_MS: i64 = 30_000;
const MAX_RECEIVE_BATCH_SIZE: usize = 100;
const SELECT_AVAILABLE_QUEUE: &str = include_str!("scripts/select_available_queue_delivery.sql");
const SELECT_AVAILABLE_SUBSCRIPTION: &str =
    include_str!("scripts/select_available_subscription_delivery.sql");
const RESERVE_DELIVERY: &str = include_str!("scripts/reserve_delivery.sql");
const COMPLETE_DELIVERY: &str = include_str!("scripts/complete_delivery.sql");
const RENEW_DELIVERY: &str = include_str!("scripts/renew_delivery.sql");
const NEXT_WAKEUP_AT: &str = include_str!("scripts/next_receive_wakeup.sql");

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
        abandon_on(&tx, namespace, id, token, now_ms)?;
        tx.commit().map_err(StoreError::Abandon)
    }

    #[cfg(test)]
    pub(crate) fn receive(
        &mut self,
        namespace: &EntityName,
        target: &DeliveryTarget,
    ) -> Result<Option<LeasedDelivery>, StoreError> {
        self.receive_with_clock(namespace, target, SystemTime::now)
    }

    #[cfg(test)]
    fn receive_with_clock(
        &mut self,
        namespace: &EntityName,
        target: &DeliveryTarget,
        now: impl FnOnce() -> SystemTime,
    ) -> Result<Option<LeasedDelivery>, StoreError> {
        Ok(self
            .receive_batch_with_clock(namespace, target, 1, now)?
            .deliveries
            .pop())
    }

    #[allow(
        dead_code,
        reason = "Synchronous callers can receive without wake-up metadata"
    )]
    pub(crate) fn receive_batch(
        &mut self,
        namespace: &EntityName,
        target: &DeliveryTarget,
        limit: usize,
    ) -> Result<Vec<LeasedDelivery>, StoreError> {
        Ok(self
            .receive_batch_with_wakeup(namespace, target, limit)?
            .deliveries)
    }

    pub(super) fn receive_batch_with_wakeup(
        &mut self,
        namespace: &EntityName,
        target: &DeliveryTarget,
        limit: usize,
    ) -> Result<ReceiveBatchResult, StoreError> {
        self.receive_batch_with_clock(namespace, target, limit, SystemTime::now)
    }

    fn receive_batch_with_clock(
        &mut self,
        namespace: &EntityName,
        target: &DeliveryTarget,
        limit: usize,
        now: impl FnOnce() -> SystemTime,
    ) -> Result<ReceiveBatchResult, StoreError> {
        validate_receive_limit(limit)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::Receive)?;
        let now_ms = system_time_to_unix_ms(now())?;
        require_delivery_target(&tx, namespace, target)?;
        expire_deliveries_on(&tx, namespace, target, now_ms)?;
        recover_expired_on(&tx, namespace, target, now_ms)?;
        dead_letter_exhausted_on(&tx, namespace, target, now_ms)?;
        let deliveries = available_candidates(&tx, namespace, target, now_ms, limit as i64)?
            .into_iter()
            .map(|candidate| reserve_delivery(&tx, namespace, target, candidate, now_ms))
            .collect::<Result<Vec<_>, _>>()?;
        let next_wakeup_at_unix_ms = if deliveries.is_empty() {
            next_wakeup_at(&tx, namespace, target, now_ms)?
        } else {
            None
        };
        tx.commit().map_err(StoreError::Receive)?;
        Ok(ReceiveBatchResult {
            deliveries,
            next_wakeup_at_unix_ms,
        })
    }
}

pub(super) fn validate_receive_limit(limit: usize) -> Result<(), StoreError> {
    if (1..=MAX_RECEIVE_BATCH_SIZE).contains(&limit) {
        Ok(())
    } else {
        Err(StoreError::InvalidReceiveLimit)
    }
}

struct ReceiveCandidate {
    id: i64,
    message_id: i64,
    attempt_count: i64,
    stored_message_id: Option<i64>,
    message_expires_at_unix_ms: Option<i64>,
}

impl ReceiveCandidate {
    fn from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            id: row.get(0)?,
            message_id: row.get(1)?,
            attempt_count: row.get(2)?,
            stored_message_id: row.get(3)?,
            message_expires_at_unix_ms: row.get(4)?,
        })
    }
}

pub(super) fn require_delivery_target(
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

fn available_candidates(
    tx: &Transaction<'_>,
    namespace: &EntityName,
    target: &DeliveryTarget,
    now_ms: i64,
    limit: i64,
) -> Result<Vec<ReceiveCandidate>, StoreError> {
    let (sql, bindings) = match target {
        DeliveryTarget::Queue(queue) => (
            SELECT_AVAILABLE_QUEUE,
            params![namespace.as_str(), queue.as_str(), now_ms, limit],
        ),
        DeliveryTarget::Subscription {
            topic,
            subscription,
        } => (
            SELECT_AVAILABLE_SUBSCRIPTION,
            params![
                namespace.as_str(),
                topic.as_str(),
                subscription.as_str(),
                now_ms,
                limit
            ],
        ),
    };
    let mut statement = tx.prepare(sql).map_err(StoreError::Receive)?;
    statement
        .query_map(bindings, ReceiveCandidate::from_row)
        .and_then(|rows| rows.collect::<rusqlite::Result<Vec<_>>>())
        .map_err(StoreError::Receive)
}

fn next_wakeup_at(
    tx: &Transaction<'_>,
    namespace: &EntityName,
    target: &DeliveryTarget,
    now_ms: i64,
) -> Result<Option<i64>, StoreError> {
    let (kind, name, subscription) = delivery_target_params(target);
    tx.query_row(
        NEXT_WAKEUP_AT,
        params![
            namespace.as_str(),
            kind,
            name,
            subscription,
            now_ms,
            MAX_ATTEMPTS as i64
        ],
        |row| row.get(0),
    )
    .map_err(StoreError::Receive)
}

fn reserve_delivery(
    tx: &Transaction<'_>,
    namespace: &EntityName,
    target: &DeliveryTarget,
    candidate: ReceiveCandidate,
    now_ms: i64,
) -> Result<LeasedDelivery, StoreError> {
    let id = delivery_id_from_sql(candidate.id)?;
    if candidate.stored_message_id.is_none() {
        return Err(StoreError::invalid_stored_data(
            "deliveries.message_id",
            None,
        ));
    }
    let invalid_attempt = || StoreError::invalid_stored_data("deliveries.attempt_count", None);
    if !(0..MAX_ATTEMPTS as i64).contains(&candidate.attempt_count) {
        return Err(invalid_attempt());
    }
    let next_attempt = candidate
        .attempt_count
        .checked_add(1)
        .ok_or_else(invalid_attempt)?;
    let attempt_count = u64::try_from(next_attempt)
        .ok()
        .and_then(NonZeroU64::new)
        .ok_or_else(invalid_attempt)?;
    let normal_expiration = now_ms
        .checked_add(LEASE_DURATION_MS)
        .ok_or(StoreError::TimestampOutOfRange)?;
    let expires_at_ms = candidate
        .message_expires_at_unix_ms
        .map_or(normal_expiration, |message_expiration| {
            normal_expiration.min(message_expiration)
        });
    if expires_at_ms <= now_ms {
        return Err(StoreError::invalid_stored_data("expires_at_unix_ms", None));
    }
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

    let message = get_delivery_message_on(tx, namespace, target, candidate.message_id)?;

    Ok(LeasedDelivery::new(
        id,
        namespace.clone(),
        target.clone(),
        message,
        lease,
        attempt_count,
    ))
}

fn delivery_id_to_sql(id: DeliveryId) -> rusqlite::Result<i64> {
    i64::try_from(id.as_u64())
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
}
