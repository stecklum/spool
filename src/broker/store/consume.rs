#[cfg(test)]
use crate::broker::crash_support::{CrashPoint, checkpoint};

use std::{collections::HashSet, num::NonZeroU64, time::SystemTime};

use rusqlite::{OptionalExtension, Transaction, TransactionBehavior, params};

use crate::broker::{
    delivery::{
        CompleteResult, CompleteStatus, DeliveryId, DeliveryTarget, Lease, LeaseSettlement,
        LeaseToken, LeasedDelivery,
    },
    message::EntityName,
    retry::MAX_ATTEMPTS,
    security::authorization::ConsumerAccess,
};

use super::{
    RawStoredMessage, ReceiveBatchResult, SqliteMessageStore, StoreError, delivery_id_from_sql,
    delivery_target_params, message_id_from_sql,
    recovery::{abandon_on, dead_letter_exhausted_on, expire_deliveries_on, recover_expired_on},
    resources::require_delivery_target,
    system_time_to_unix_ms, unix_ms_to_system_time,
};

#[cfg(test)]
pub(super) mod crash_tests;
#[cfg(test)]
mod tests;

pub(super) const RECOVERY_BUDGET: usize = 32;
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
        access: &ConsumerAccess,
        settlement: &LeaseSettlement,
    ) -> Result<(), StoreError> {
        let result = self.complete_with_clock(access, settlement, SystemTime::now);
        self.record_settlement(&result, &self.metrics.completed);
        result
    }

    pub(super) fn complete_with_clock(
        &mut self,
        access: &ConsumerAccess,
        settlement: &LeaseSettlement,
        now: impl FnOnce() -> SystemTime,
    ) -> Result<(), StoreError> {
        let (tx, now_ms) = self.begin_settlement(now, StoreError::Complete)?;
        complete_on(&tx, access, settlement, now_ms)?;
        tx.commit().map_err(StoreError::Complete)
    }

    pub(crate) fn complete_batch(
        &mut self,
        access: &ConsumerAccess,
        namespace: &EntityName,
        settlements: &[LeaseSettlement],
    ) -> Result<Vec<CompleteResult>, StoreError> {
        self.complete_batch_with_clock(access, namespace, settlements, SystemTime::now)
    }

    fn complete_batch_with_clock(
        &mut self,
        access: &ConsumerAccess,
        namespace: &EntityName,
        settlements: &[LeaseSettlement],
        now: impl FnOnce() -> SystemTime,
    ) -> Result<Vec<CompleteResult>, StoreError> {
        if !(1..=100).contains(&settlements.len()) {
            return Err(StoreError::InvalidCompleteBatch);
        }
        let mut ids = HashSet::with_capacity(settlements.len());
        for settlement in settlements {
            if &settlement.namespace != namespace || !ids.insert(settlement.delivery_id) {
                return Err(StoreError::InvalidCompleteBatch);
            }
        }

        let (tx, now_ms) = self.begin_settlement(now, StoreError::Complete)?;
        let mut results = Vec::with_capacity(settlements.len());
        #[cfg(test)]
        let mut first = true;
        for settlement in settlements {
            let status = match complete_on(&tx, access, settlement, now_ms) {
                Ok(()) => CompleteStatus::Completed,
                Err(StoreError::LeaseLost) => CompleteStatus::LeaseLost,
                Err(error) => return Err(error),
            };
            results.push(CompleteResult {
                delivery_id: settlement.delivery_id,
                status,
            });
            #[cfg(test)]
            if status == CompleteStatus::Completed && std::mem::take(&mut first) {
                checkpoint(CrashPoint::AfterFirstBatchComplete);
            }
        }
        tx.commit().map_err(StoreError::Complete)?;
        #[cfg(test)]
        checkpoint(CrashPoint::AfterBatchCompleteCommit);
        let completed = results
            .iter()
            .filter(|result| result.status == CompleteStatus::Completed)
            .count();
        if completed != 0 {
            self.metrics.completed.add(completed as u64, &[]);
        }
        if completed < results.len() {
            self.metrics
                .lease_lost
                .add((results.len() - completed) as u64, &[]);
        }
        Ok(results)
    }

    pub(crate) fn renew(
        &mut self,
        access: &ConsumerAccess,
        settlement: &LeaseSettlement,
    ) -> Result<Lease, StoreError> {
        let result = self.renew_with_clock(access, settlement, SystemTime::now);
        self.record_settlement(&result, &self.metrics.renewed);
        result
    }

    fn renew_with_clock(
        &mut self,
        access: &ConsumerAccess,
        settlement: &LeaseSettlement,
        now: impl FnOnce() -> SystemTime,
    ) -> Result<Lease, StoreError> {
        let (tx, now_ms) = self.begin_settlement(now, StoreError::Renew)?;
        let minimum_expiration = now_ms
            .checked_add(LEASE_DURATION_MS)
            .ok_or(StoreError::TimestampOutOfRange)?;
        let id = authorized_settlement_id(&tx, settlement, now_ms, access, StoreError::Renew)?;

        let expires_at_ms = tx
            .query_row(
                RENEW_DELIVERY,
                params![
                    minimum_expiration,
                    settlement.namespace.as_str(),
                    id,
                    settlement.token.as_bytes().as_slice(),
                    now_ms
                ],
                |row| row.get(0),
            )
            .optional()
            .map_err(StoreError::Renew)?
            .ok_or(StoreError::LeaseLost)?;

        let lease = Lease::new(settlement.token, unix_ms_to_system_time(expires_at_ms)?);

        tx.commit().map_err(StoreError::Renew)?;
        Ok(lease)
    }

    pub(crate) fn abandon(
        &mut self,
        access: &ConsumerAccess,
        settlement: &LeaseSettlement,
    ) -> Result<(), StoreError> {
        let result = self.abandon_with_clock(access, settlement, SystemTime::now);
        self.record_settlement(&result, &self.metrics.abandoned);
        result
    }

    fn abandon_with_clock(
        &mut self,
        access: &ConsumerAccess,
        settlement: &LeaseSettlement,
        now: impl FnOnce() -> SystemTime,
    ) -> Result<(), StoreError> {
        let (tx, now_ms) = self.begin_settlement(now, StoreError::Abandon)?;
        let id = authorized_settlement_id(&tx, settlement, now_ms, access, StoreError::Abandon)?;
        let delta = abandon_on(&tx, &settlement.namespace, id, settlement.token, now_ms)?;
        tx.commit().map_err(StoreError::Abandon)?;
        delta.emit(&self.metrics);
        Ok(())
    }

    #[cfg(all(unix, feature = "experimental-amqp"))]
    pub(crate) fn release(
        &mut self,
        access: &ConsumerAccess,
        settlement: &LeaseSettlement,
    ) -> Result<(), StoreError> {
        let result = self.release_with_clock(access, settlement, SystemTime::now);
        if matches!(result, Err(StoreError::LeaseLost)) {
            self.metrics.lease_lost.add(1, &[]);
        }
        result
    }

    #[cfg(all(unix, feature = "experimental-amqp"))]
    fn release_with_clock(
        &mut self,
        access: &ConsumerAccess,
        settlement: &LeaseSettlement,
        now: impl FnOnce() -> SystemTime,
    ) -> Result<(), StoreError> {
        let (tx, now_ms) = self.begin_settlement(now, StoreError::Release)?;
        let id = authorized_settlement_id(&tx, settlement, now_ms, access, StoreError::Release)?;
        let changed = tx
            .execute(
                include_str!("scripts/release_delivery.sql"),
                params![
                    now_ms,
                    settlement.namespace.as_str(),
                    id,
                    settlement.token.as_bytes().as_slice(),
                ],
            )
            .map_err(StoreError::Release)?;
        if changed != 1 {
            return Err(StoreError::LeaseLost);
        }
        tx.commit().map_err(StoreError::Release)
    }

    fn record_settlement<T>(
        &self,
        result: &Result<T, StoreError>,
        success: &opentelemetry::metrics::Counter<u64>,
    ) {
        match result {
            Ok(_) => success.add(1, &[]),
            Err(StoreError::LeaseLost) => self.metrics.lease_lost.add(1, &[]),
            Err(_) => {}
        }
    }

    fn begin_settlement(
        &mut self,
        now: impl FnOnce() -> SystemTime,
        map_error: fn(rusqlite::Error) -> StoreError,
    ) -> Result<(Transaction<'_>, i64), StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(map_error)?;
        let now_ms = system_time_to_unix_ms(now())?;
        Ok((tx, now_ms))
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
            .receive_batch_with_clock(&ConsumerAccess::Trusted, namespace, target, 1, now)?
            .deliveries
            .pop())
    }

    #[allow(
        dead_code,
        reason = "Synchronous callers can receive without wake-up metadata"
    )]
    pub(crate) fn receive_batch(
        &mut self,
        access: &ConsumerAccess,
        namespace: &EntityName,
        target: &DeliveryTarget,
        limit: usize,
    ) -> Result<Vec<LeasedDelivery>, StoreError> {
        loop {
            let batch = self.receive_batch_with_wakeup(access, namespace, target, limit)?;
            if !batch.continue_recovery {
                return Ok(batch.deliveries);
            }
        }
    }

    pub(super) fn receive_batch_with_wakeup(
        &mut self,
        access: &ConsumerAccess,
        namespace: &EntityName,
        target: &DeliveryTarget,
        limit: usize,
    ) -> Result<ReceiveBatchResult, StoreError> {
        self.receive_batch_with_clock(access, namespace, target, limit, SystemTime::now)
    }

    pub(super) fn receive_batch_with_clock(
        &mut self,
        access: &ConsumerAccess,
        namespace: &EntityName,
        target: &DeliveryTarget,
        limit: usize,
        now: impl FnOnce() -> SystemTime,
    ) -> Result<ReceiveBatchResult, StoreError> {
        self.receive_batch_checked(access, namespace, target, limit, now, |_| Ok(()))
    }

    pub(super) fn receive_batch_checked(
        &mut self,
        access: &ConsumerAccess,
        namespace: &EntityName,
        target: &DeliveryTarget,
        limit: usize,
        now: impl FnOnce() -> SystemTime,
        check: impl Fn(&LeasedDelivery) -> Result<(), StoreError>,
    ) -> Result<ReceiveBatchResult, StoreError> {
        access
            .authorize(namespace, target)
            .map_err(|_| StoreError::Forbidden)?;
        validate_receive_limit(limit)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::Receive)?;
        let now_ms = system_time_to_unix_ms(now())?;
        require_delivery_target(&tx, namespace, target)?;
        let ttl_expired = expire_deliveries_on(&tx, namespace, target, now_ms, RECOVERY_BUDGET)?;
        let remaining = RECOVERY_BUDGET - ttl_expired;
        let mut delta = recover_expired_on(&tx, namespace, target, now_ms, remaining)?;
        delta.ttl_expired = ttl_expired;
        let remaining = remaining - delta.max_attempts - delta.retries_scheduled;
        let exhausted = dead_letter_exhausted_on(&tx, namespace, target, now_ms, remaining)?;
        delta.max_attempts += exhausted;
        // Finish the due transitions before choosing deliveries in retry-time order.
        // An exactly full final block costs one extra trip through the mailbox.
        if exhausted == remaining {
            tx.commit().map_err(StoreError::Receive)?;
            delta.emit(&self.metrics);
            return Ok(ReceiveBatchResult {
                deliveries: Vec::new(),
                next_wakeup_at_unix_ms: None,
                continue_recovery: true,
            });
        }
        let deliveries = available_candidates(&tx, namespace, target, now_ms, limit as i64)?
            .into_iter()
            .map(|candidate| {
                reserve_delivery(
                    &tx,
                    namespace,
                    target,
                    candidate,
                    now_ms,
                    access.lease_owner(),
                    &check,
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        let next_wakeup_at_unix_ms = if deliveries.is_empty() {
            next_wakeup_at(&tx, namespace, target, now_ms)?
        } else {
            None
        };
        tx.commit().map_err(StoreError::Receive)?;
        #[cfg(test)]
        if !deliveries.is_empty() {
            checkpoint(CrashPoint::AfterReceiveCommit);
        }
        delta.emit(&self.metrics);
        if !deliveries.is_empty() {
            self.metrics.received.add(deliveries.len() as u64, &[]);
        }
        Ok(ReceiveBatchResult {
            deliveries,
            next_wakeup_at_unix_ms,
            continue_recovery: false,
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
    attempt_count: i64,
    message: Option<Result<RawStoredMessage, StoreError>>,
    message_expires_at_unix_ms: Option<i64>,
}

impl ReceiveCandidate {
    fn from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        let message_id: Option<i64> = row.get("id")?;
        // Preserve message read errors separately from errors selecting deliveries.
        let message = message_id.map(|id| {
            message_id_from_sql(id).map_err(|error| {
                StoreError::invalid_stored_data("deliveries.message_id", Some(error))
            })?;
            RawStoredMessage::from_row(row).map_err(StoreError::Read)
        });
        Ok(Self {
            id: row.get("delivery_id")?,
            attempt_count: row.get("attempt_count")?,
            message,
            message_expires_at_unix_ms: row.get("expires_at_unix_ms")?,
        })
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
    owner_application: Option<&str>,
    check: &impl Fn(&LeasedDelivery) -> Result<(), StoreError>,
) -> Result<LeasedDelivery, StoreError> {
    let id = delivery_id_from_sql(candidate.id)?;
    let message = candidate
        .message
        .ok_or_else(|| StoreError::invalid_stored_data("deliveries.message_id", None))?;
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
    let delivery = LeasedDelivery::new(
        id,
        namespace.clone(),
        target.clone(),
        message?.try_into()?,
        lease,
        attempt_count,
    );
    check(&delivery)?;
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
                now_ms,
                owner_application
            ],
        )
        .map_err(StoreError::Receive)?;
    if affected != 1 {
        return Err(StoreError::invalid_stored_data(
            "deliveries.reservation",
            None,
        ));
    }

    Ok(delivery)
}

fn delivery_id_to_sql(id: DeliveryId) -> rusqlite::Result<i64> {
    i64::try_from(id.as_u64())
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
}

fn complete_on(
    tx: &Transaction<'_>,
    access: &ConsumerAccess,
    settlement: &LeaseSettlement,
    now_ms: i64,
) -> Result<(), StoreError> {
    let id = authorized_settlement_id(tx, settlement, now_ms, access, StoreError::Complete)?;
    let token_bytes: &[u8] = settlement.token.as_bytes();
    let affected = tx
        .execute(
            COMPLETE_DELIVERY,
            params![now_ms, settlement.namespace.as_str(), id, token_bytes],
        )
        .map_err(StoreError::Complete)?;
    match affected {
        0 => Err(StoreError::LeaseLost),
        1 => Ok(()),
        _ => Err(StoreError::invalid_stored_data("deliveries.complete", None)),
    }
}

fn authorized_settlement_id(
    tx: &Transaction<'_>,
    settlement: &LeaseSettlement,
    now_ms: i64,
    access: &ConsumerAccess,
    map_error: fn(rusqlite::Error) -> StoreError,
) -> Result<i64, StoreError> {
    let id = delivery_id_to_sql(settlement.delivery_id).map_err(map_error)?;
    let ConsumerAccess::Application { identity, .. } = access else {
        return Ok(id);
    };
    let namespace = &settlement.namespace;
    if identity.namespace() != namespace {
        return Err(StoreError::LeaseLost);
    }
    let (kind, name, subscription): (String, String, Option<String>) = tx
        .query_row(
            include_str!("scripts/select_owned_lease_target.sql"),
            params![
                namespace.as_str(),
                id,
                settlement.token.as_bytes().as_slice(),
                now_ms,
                identity.application().as_str()
            ],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()
        .map_err(StoreError::ReadLeaseScope)?
        .ok_or(StoreError::LeaseLost)?;
    let name: EntityName = name
        .parse()
        .map_err(|error| StoreError::invalid_stored_data("deliveries.target_name", Some(error)))?;
    let target = match (kind.as_str(), subscription) {
        ("queue", None) => DeliveryTarget::Queue(name),
        ("topic", Some(subscription)) => DeliveryTarget::Subscription {
            topic: name,
            subscription: subscription.parse().map_err(|error| {
                StoreError::invalid_stored_data("deliveries.subscription_name", Some(error))
            })?,
        },
        _ => return Err(StoreError::invalid_stored_data("deliveries.target", None)),
    };
    access
        .authorize(namespace, &target)
        .map_err(|_| StoreError::LeaseLost)?;
    Ok(id)
}
