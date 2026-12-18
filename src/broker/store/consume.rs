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
    retry::DeadLetterReason,
    security::authorization::ConsumerAccess,
};

use super::history::{self, Transport};
use super::{
    RawStoredMessage, ReceiveBatchResult, SqliteMessageStore, StoreError, delivery_id_from_sql,
    delivery_pause::{TargetClock, target_clock},
    message_id_from_sql,
    recovery::{abandon_on, dead_letter_exhausted_on, expire_deliveries_on, recover_expired_on},
    resources::require_delivery_target,
    system_time_to_unix_ms, unix_ms_to_system_time,
};

#[cfg(test)]
pub(super) mod crash_tests;
#[cfg(test)]
mod tests;

pub(super) const RECOVERY_BUDGET: usize = 32;
use crate::broker::limits::LEASE_DURATION_MS;
const MAX_RECEIVE_BATCH_SIZE: usize = 100;
const SELECT_AVAILABLE_QUEUE: &str = include_str!("scripts/select_available_queue_delivery.sql");
const SELECT_AVAILABLE_SUBSCRIPTION: &str =
    include_str!("scripts/select_available_subscription_delivery.sql");
const RESERVE_DELIVERY: &str = include_str!("scripts/reserve_delivery.sql");
const COMPLETE_DELIVERY: &str = include_str!("scripts/complete_delivery.sql");
const DEAD_LETTER_DELIVERY: &str = include_str!("scripts/dead_letter_delivery.sql");
const RENEW_DELIVERY: &str = include_str!("scripts/renew_delivery.sql");
const NEXT_QUEUE_WAKEUP: &str = include_str!("scripts/next_queue_wakeup.sql");
const NEXT_SUBSCRIPTION_WAKEUP: &str = include_str!("scripts/next_subscription_wakeup.sql");

pub(super) struct CompletedBatch {
    pub(super) results: Vec<CompleteResult>,
    pub(super) promoted_queues: HashSet<EntityName>,
}

impl SqliteMessageStore {
    pub(super) fn complete(
        &mut self,
        access: &ConsumerAccess,
        settlement: &LeaseSettlement,
    ) -> Result<Option<EntityName>, StoreError> {
        let result = self.complete_with_clock(access, settlement, SystemTime::now);
        self.record_settlement(&result, &self.metrics.completed, &[]);
        result
    }

    pub(super) fn complete_with_clock(
        &mut self,
        access: &ConsumerAccess,
        settlement: &LeaseSettlement,
        now: impl FnOnce() -> SystemTime,
    ) -> Result<Option<EntityName>, StoreError> {
        let (tx, now_ms) = self.begin_settlement(now, StoreError::Complete)?;
        let promoted = finish_on(
            &tx,
            access,
            settlement,
            now_ms,
            COMPLETE_DELIVERY,
            StoreError::Complete,
        )?;
        tx.commit().map_err(StoreError::Complete)?;
        Ok(promoted)
    }

    pub(super) fn complete_batch(
        &mut self,
        access: &ConsumerAccess,
        namespace: &EntityName,
        settlements: &[LeaseSettlement],
    ) -> Result<CompletedBatch, StoreError> {
        self.complete_batch_with_clock(access, namespace, settlements, SystemTime::now)
    }

    fn complete_batch_with_clock(
        &mut self,
        access: &ConsumerAccess,
        namespace: &EntityName,
        settlements: &[LeaseSettlement],
        now: impl FnOnce() -> SystemTime,
    ) -> Result<CompletedBatch, StoreError> {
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
        let mut promoted_queues = HashSet::new();
        #[cfg(test)]
        let mut first = true;
        for settlement in settlements {
            let status = match finish_on(
                &tx,
                access,
                settlement,
                now_ms,
                COMPLETE_DELIVERY,
                StoreError::Complete,
            ) {
                Ok(queue) => {
                    promoted_queues.extend(queue);
                    CompleteStatus::Completed
                }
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
        Ok(CompletedBatch {
            results,
            promoted_queues,
        })
    }

    pub(crate) fn renew(
        &mut self,
        access: &ConsumerAccess,
        settlement: &LeaseSettlement,
    ) -> Result<(Lease, DeliveryTarget), StoreError> {
        let result = self.renew_with_clock(access, settlement, SystemTime::now);
        self.record_settlement(&result, &self.metrics.renewed, &[]);
        result
    }

    pub(super) fn renew_with_clock(
        &mut self,
        access: &ConsumerAccess,
        settlement: &LeaseSettlement,
        now: impl FnOnce() -> SystemTime,
    ) -> Result<(Lease, DeliveryTarget), StoreError> {
        let (tx, now_ms) = self.begin_settlement(now, StoreError::Renew)?;
        let minimum_expiration = now_ms
            .checked_add(LEASE_DURATION_MS)
            .ok_or(StoreError::TimestampOutOfRange)?;
        let id = authorized_settlement_id(&tx, settlement, now_ms, access, StoreError::Renew)?;
        let (target, clock) =
            leased_delivery_clock(&tx, settlement, id, now_ms, StoreError::Renew)?;

        let expires_at_ms = tx
            .query_row(
                RENEW_DELIVERY,
                params![
                    minimum_expiration,
                    settlement.namespace.as_str(),
                    id,
                    settlement.token.as_bytes().as_slice(),
                    now_ms,
                    clock.offset_ms,
                ],
                |row| row.get(0),
            )
            .optional()
            .map_err(StoreError::Renew)?
            .ok_or(StoreError::LeaseLost)?;

        history::renew(&tx, id, expires_at_ms).map_err(StoreError::Renew)?;
        let lease = Lease::new(settlement.token, unix_ms_to_system_time(expires_at_ms)?);

        tx.commit().map_err(StoreError::Renew)?;
        Ok((lease, target))
    }

    pub(super) fn dead_letter(
        &mut self,
        access: &ConsumerAccess,
        settlement: &LeaseSettlement,
    ) -> Result<Option<EntityName>, StoreError> {
        let result = self.dead_letter_with_clock(access, settlement, SystemTime::now);
        self.record_settlement(
            &result,
            &self.metrics.dead_lettered,
            &[opentelemetry::KeyValue::new(
                "reason",
                DeadLetterReason::ConsumerRejected.as_str(),
            )],
        );
        result
    }

    fn dead_letter_with_clock(
        &mut self,
        access: &ConsumerAccess,
        settlement: &LeaseSettlement,
        now: impl FnOnce() -> SystemTime,
    ) -> Result<Option<EntityName>, StoreError> {
        let (tx, now_ms) = self.begin_settlement(now, StoreError::DeadLetter)?;
        let promoted = finish_on(
            &tx,
            access,
            settlement,
            now_ms,
            DEAD_LETTER_DELIVERY,
            StoreError::DeadLetter,
        )?;
        tx.commit().map_err(StoreError::DeadLetter)?;
        Ok(promoted)
    }

    pub(crate) fn abandon(
        &mut self,
        access: &ConsumerAccess,
        settlement: &LeaseSettlement,
    ) -> Result<DeliveryTarget, StoreError> {
        let result = self.abandon_with_clock(access, settlement, SystemTime::now);
        self.record_settlement(&result, &self.metrics.abandoned, &[]);
        result
    }

    pub(super) fn abandon_with_clock(
        &mut self,
        access: &ConsumerAccess,
        settlement: &LeaseSettlement,
        now: impl FnOnce() -> SystemTime,
    ) -> Result<DeliveryTarget, StoreError> {
        let (tx, now_ms) = self.begin_settlement(now, StoreError::Abandon)?;
        let id = authorized_settlement_id(&tx, settlement, now_ms, access, StoreError::Abandon)?;
        let (target, clock) =
            leased_delivery_clock(&tx, settlement, id, now_ms, StoreError::Abandon)?;
        let delta = abandon_on(&tx, &settlement.namespace, id, settlement.token, clock)?;
        tx.commit().map_err(StoreError::Abandon)?;
        delta.emit(&self.metrics);
        Ok(target)
    }

    #[cfg(all(unix, feature = "amqp"))]
    pub(crate) fn release(
        &mut self,
        access: &ConsumerAccess,
        settlement: &LeaseSettlement,
    ) -> Result<DeliveryTarget, StoreError> {
        let result = self.release_with_clock(access, settlement, SystemTime::now);
        if matches!(result, Err(StoreError::LeaseLost)) {
            self.metrics.lease_lost.add(1, &[]);
        }
        result
    }

    #[cfg(all(unix, feature = "amqp"))]
    fn release_with_clock(
        &mut self,
        access: &ConsumerAccess,
        settlement: &LeaseSettlement,
        now: impl FnOnce() -> SystemTime,
    ) -> Result<DeliveryTarget, StoreError> {
        let (tx, now_ms) = self.begin_settlement(now, StoreError::Release)?;
        let id = authorized_settlement_id(&tx, settlement, now_ms, access, StoreError::Release)?;
        let (target, clock) =
            leased_delivery_clock(&tx, settlement, id, now_ms, StoreError::Release)?;
        let changed = tx
            .execute(
                include_str!("scripts/release_delivery.sql"),
                params![
                    now_ms,
                    settlement.namespace.as_str(),
                    id,
                    settlement.token.as_bytes().as_slice(),
                    clock.logical_ms(),
                ],
            )
            .map_err(StoreError::Release)?;
        if changed != 1 {
            return Err(StoreError::LeaseLost);
        }
        history::release(&tx, id, now_ms).map_err(StoreError::Release)?;
        tx.commit().map_err(StoreError::Release)?;
        Ok(target)
    }

    fn record_settlement<T>(
        &self,
        result: &Result<T, StoreError>,
        success: &opentelemetry::metrics::Counter<u64>,
        attributes: &[opentelemetry::KeyValue],
    ) {
        match result {
            Ok(_) => success.add(1, attributes),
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
        self.receive_batch_checked((access, Transport::Http), namespace, target, limit, now, Ok)
    }

    pub(super) fn receive_batch_checked<T>(
        &mut self,
        (access, transport): (&ConsumerAccess, Transport),
        namespace: &EntityName,
        target: &DeliveryTarget,
        limit: usize,
        now: impl FnOnce() -> SystemTime,
        prepare: impl Fn(LeasedDelivery) -> Result<T, StoreError>,
    ) -> Result<ReceiveBatchResult<T>, StoreError> {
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
        let clock = target_clock(&tx, namespace, target, now_ms)?;
        let ttl_expired = expire_deliveries_on(&tx, namespace, target, clock, RECOVERY_BUDGET)?;
        let remaining = RECOVERY_BUDGET - ttl_expired;
        let mut delta = recover_expired_on(&tx, namespace, target, now_ms, remaining)?;
        delta.ttl_expired = ttl_expired;
        let remaining = remaining - delta.max_attempts - delta.retry_count();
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
        let candidates = if clock.paused {
            Vec::new()
        } else {
            available_candidates(&tx, namespace, target, clock.logical_ms(), limit as i64)?
        };
        let deliveries = candidates
            .into_iter()
            .map(|candidate| {
                reserve_delivery(
                    &tx,
                    namespace,
                    target,
                    candidate,
                    clock,
                    (access.lease_owner(), transport),
                    &prepare,
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        let next_wakeup_at_unix_ms = if deliveries.is_empty() {
            next_wakeup_at(&tx, namespace, target, clock)?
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
    max_attempts: i64,
    message: Option<Result<RawStoredMessage, StoreError>>,
    logical_expiration_ms: Option<i64>,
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
            max_attempts: row.get("retry_max_attempts")?,
            message,
            logical_expiration_ms: row.get("delivery_expiration_ms")?,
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
    clock: TargetClock,
) -> Result<Option<i64>, StoreError> {
    // NULL disables the target-clock seeks during a pause. Lease deadlines
    // use wall time and continue to wake receivers even while paused.
    let active_now = (!clock.paused).then_some(clock.logical_ms());
    let (sql, bindings) = match target {
        DeliveryTarget::Queue(queue) => (
            NEXT_QUEUE_WAKEUP,
            params![
                namespace.as_str(),
                queue.as_str(),
                clock.wall_ms,
                active_now
            ],
        ),
        DeliveryTarget::Subscription {
            topic,
            subscription,
        } => (
            NEXT_SUBSCRIPTION_WAKEUP,
            params![
                namespace.as_str(),
                topic.as_str(),
                clock.wall_ms,
                active_now,
                subscription.as_str()
            ],
        ),
    };
    tx.prepare_cached(sql)
        .and_then(|mut statement| {
            statement.query_row(bindings, |row| {
                let lease: Option<i64> = row.get(0)?;
                let deadline: Option<i64> = row.get(1)?;
                Ok(lease
                    .into_iter()
                    .chain(deadline.map(|at| clock.to_wall(at)))
                    .min())
            })
        })
        .map_err(StoreError::Receive)
}

fn reserve_delivery<T>(
    tx: &Transaction<'_>,
    namespace: &EntityName,
    target: &DeliveryTarget,
    candidate: ReceiveCandidate,
    clock: TargetClock,
    (owner_application, transport): (Option<&str>, Transport),
    prepare: &impl Fn(LeasedDelivery) -> Result<T, StoreError>,
) -> Result<T, StoreError> {
    let id = delivery_id_from_sql(candidate.id)?;
    let message = candidate
        .message
        .ok_or_else(|| StoreError::invalid_stored_data("deliveries.message_id", None))?;
    let invalid_attempt = || StoreError::invalid_stored_data("deliveries.attempt_count", None);
    if !(0..candidate.max_attempts).contains(&candidate.attempt_count) {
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
    let normal_expiration = clock
        .wall_ms
        .checked_add(LEASE_DURATION_MS)
        .ok_or(StoreError::TimestampOutOfRange)?;
    let expires_at_ms = candidate
        .logical_expiration_ms
        .map_or(normal_expiration, |message_expiration| {
            normal_expiration.min(clock.to_wall(message_expiration))
        });
    if expires_at_ms <= clock.wall_ms {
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
    // A rejected candidate consumes neither an attempt nor a lease. The
    // prepared result is only returned to the adapter after the batch commits.
    let prepared = prepare(delivery)?;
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
                clock.logical_ms(),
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

    history::reserve(
        tx,
        candidate.id,
        next_attempt,
        clock.wall_ms,
        expires_at_ms,
        owner_application,
        transport,
    )
    .map_err(StoreError::Receive)?;
    Ok(prepared)
}

fn delivery_id_to_sql(id: DeliveryId) -> rusqlite::Result<i64> {
    i64::try_from(id.as_u64())
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
}

// A terminal update can expose a new head. Check the indexed pending set
// after the trigger has run, and only for an ordered lease. Callers must
// commit before passing the affected queue to waiting receivers.
fn finish_on(
    tx: &Transaction<'_>,
    access: &ConsumerAccess,
    settlement: &LeaseSettlement,
    now_ms: i64,
    sql: &str,
    map_error: fn(rusqlite::Error) -> StoreError,
) -> Result<Option<EntityName>, StoreError> {
    let id = authorized_settlement_id(tx, settlement, now_ms, access, map_error)?;
    let namespace = settlement.namespace.as_str();
    let ordered = tx
        .prepare_cached(sql)
        .and_then(|mut statement| {
            statement.query_row(
                params![
                    now_ms,
                    namespace,
                    id,
                    settlement.token.as_bytes().as_slice()
                ],
                |row| {
                    let key: Option<String> = row.get(0)?;
                    key.map(|key| Ok((key, row.get::<_, String>(1)?)))
                        .transpose()
                },
            )
        })
        .optional()
        .map_err(map_error)?
        .ok_or(StoreError::LeaseLost)?;
    let Some((key, name)) = ordered else {
        return Ok(None);
    };
    let promoted = tx.prepare_cached(
        "SELECT 1 FROM deliveries INDEXED BY deliveries_ordering_pending WHERE namespace=?1 AND target_name=?2
         AND ordering_key=?3 AND state IN ('available', 'leased') AND ordering_blocked=0"
    ).and_then(|mut statement| statement.exists(params![namespace, name, key])).map_err(map_error)?;
    if !promoted {
        return Ok(None);
    }
    name.parse()
        .map(Some)
        .map_err(|error| StoreError::invalid_stored_data("deliveries.target_name", Some(error)))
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
    let target = stored_target(kind, name, subscription)?;
    access
        .authorize(namespace, &target)
        .map_err(|_| StoreError::LeaseLost)?;
    Ok(id)
}

fn stored_target(
    kind: String,
    name: String,
    subscription: Option<String>,
) -> Result<DeliveryTarget, StoreError> {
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
    Ok(target)
}

fn leased_delivery_clock(
    tx: &Transaction<'_>,
    settlement: &LeaseSettlement,
    id: i64,
    now_ms: i64,
    map_error: fn(rusqlite::Error) -> StoreError,
) -> Result<(DeliveryTarget, TargetClock), StoreError> {
    let (kind, name, subscription) = tx
        .query_row(
            "SELECT target_kind,target_name,subscription_name FROM deliveries
             WHERE namespace=?1 AND id=?2 AND state='leased' AND lease_token=?3
               AND lease_expires_at_unix_ms>?4",
            params![
                settlement.namespace.as_str(),
                id,
                settlement.token.as_bytes().as_slice(),
                now_ms
            ],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()
        .map_err(map_error)?
        .ok_or(StoreError::LeaseLost)?;
    let target = stored_target(kind, name, subscription)?;
    let clock = target_clock(tx, &settlement.namespace, &target, now_ms)?;
    Ok((target, clock))
}
