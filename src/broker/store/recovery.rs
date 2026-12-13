use std::num::NonZeroU64;

use rusqlite::{OptionalExtension, Row, Transaction, params};

use crate::broker::{
    delivery::{DeliveryTarget, LeaseToken},
    message::EntityName,
    retry::{FailureDecision, RetryPolicy},
};

use super::{
    StoreError, delivery_id_from_sql,
    delivery_pause::{TargetClock, offset_at},
    delivery_target_params,
};

const SELECT_ABANDON_CANDIDATE: &str = include_str!("scripts/select_abandon_candidate.sql");
const SELECT_EXPIRED_QUEUE: &str = include_str!("scripts/select_expired_queue.sql");
const SELECT_EXPIRED_SUBSCRIPTION: &str = include_str!("scripts/select_expired_subscription.sql");
const TRANSITION_FAILED_DELIVERY: &str = include_str!("scripts/transition_failed_delivery.sql");
const EXPIRE_DELIVERIES: &str = include_str!("scripts/expire_deliveries.sql");
const DEAD_LETTER_EXHAUSTED: &str = include_str!("scripts/dead_letter_exhausted.sql");

#[derive(Default)]
pub(super) struct RecoveryDelta {
    pub(super) ttl_expired: usize,
    pub(super) max_attempts: usize,
    retries: Vec<(i64, FailureSource, &'static str)>,
}

impl RecoveryDelta {
    pub(super) fn retry_count(&self) -> usize {
        self.retries.len()
    }

    fn record(
        &mut self,
        decision: FailureDecision,
        failed_at: i64,
        source: FailureSource,
        kind: &'static str,
    ) {
        match decision {
            FailureDecision::RetryAt {
                available_at_unix_ms,
            } => self
                .retries
                .push((available_at_unix_ms - failed_at, source, kind)),
            FailureDecision::DeadLetter { .. } => self.max_attempts += 1,
        }
    }

    pub(super) fn emit(&self, metrics: &crate::broker::metrics::BrokerMetrics) {
        if !self.retries.is_empty() {
            metrics
                .retries_scheduled
                .add(self.retry_count() as u64, &[]);
            for &(ms, source, kind) in &self.retries {
                metrics.retry_delay.record(
                    ms as f64 / 1000.,
                    &[
                        opentelemetry::KeyValue::new("reason", source.reason()),
                        opentelemetry::KeyValue::new("target_kind", kind),
                    ],
                );
            }
        }
        for (reason, count) in [
            ("ttl_expired", self.ttl_expired),
            ("max_attempts", self.max_attempts),
        ] {
            if count != 0 {
                metrics.dead_lettered.add(
                    count as u64,
                    &[opentelemetry::KeyValue::new("reason", reason)],
                );
            }
        }
    }
}

struct FailureCandidate {
    id: i64,
    attempt_count: i64,
    lease_token: Vec<u8>,
    lease_expires_at_unix_ms: i64,
    policy: RetryPolicy,
    kind: &'static str,
}

impl FailureCandidate {
    fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            id: row.get(0)?,
            attempt_count: row.get(1)?,
            lease_token: row.get(2)?,
            lease_expires_at_unix_ms: row.get(3)?,
            policy: super::retry_policy::from_row(row, 4)?,
            kind: if row.get::<_, String>(8)? == "queue" {
                "queue"
            } else {
                "subscription"
            },
        })
    }
}

pub(super) fn abandon_on(
    tx: &Transaction<'_>,
    namespace: &EntityName,
    id: i64,
    token: LeaseToken,
    clock: TargetClock,
) -> Result<RecoveryDelta, StoreError> {
    let candidate = tx
        .query_row(
            SELECT_ABANDON_CANDIDATE,
            params![
                namespace.as_str(),
                id,
                token.as_bytes().as_slice(),
                clock.wall_ms
            ],
            FailureCandidate::from_row,
        )
        .optional()
        .map_err(StoreError::Abandon)?
        .ok_or(StoreError::LeaseLost)?;

    let decision = transition_failed_on(
        tx,
        namespace,
        &candidate,
        clock.logical_ms(),
        clock.wall_ms,
        FailureSource::Abandon,
    )?;
    let mut delta = RecoveryDelta::default();
    delta.record(
        decision,
        clock.logical_ms(),
        FailureSource::Abandon,
        candidate.kind,
    );
    Ok(delta)
}

pub(super) fn recover_expired_on(
    tx: &Transaction<'_>,
    namespace: &EntityName,
    target: &DeliveryTarget,
    now_ms: i64,
    budget: usize,
) -> Result<RecoveryDelta, StoreError> {
    let (sql, bindings) = match target {
        DeliveryTarget::Queue(queue) => (
            SELECT_EXPIRED_QUEUE,
            params![namespace.as_str(), queue.as_str(), now_ms, budget as i64],
        ),
        DeliveryTarget::Subscription {
            topic,
            subscription,
        } => (
            SELECT_EXPIRED_SUBSCRIPTION,
            params![
                namespace.as_str(),
                topic.as_str(),
                now_ms,
                subscription.as_str(),
                budget as i64
            ],
        ),
    };
    let candidates = {
        let mut statement = tx.prepare(sql).map_err(StoreError::Receive)?;
        statement
            .query_map(bindings, FailureCandidate::from_row)
            .and_then(|rows| rows.collect::<rusqlite::Result<Vec<_>>>())
            .map_err(StoreError::Receive)?
    };
    let mut delta = RecoveryDelta::default();
    for candidate in candidates {
        let failed_at_ms = candidate.lease_expires_at_unix_ms;
        let logical_failure = failed_at_ms - offset_at(tx, namespace, target, failed_at_ms)?;
        delta.record(
            transition_failed_on(
                tx,
                namespace,
                &candidate,
                logical_failure,
                now_ms,
                FailureSource::Expired,
            )?,
            logical_failure,
            FailureSource::Expired,
            candidate.kind,
        );
    }
    Ok(delta)
}

pub(super) fn expire_deliveries_on(
    tx: &Transaction<'_>,
    namespace: &EntityName,
    target: &DeliveryTarget,
    clock: TargetClock,
    budget: usize,
) -> Result<usize, StoreError> {
    let (kind, name, subscription) = delivery_target_params(target);
    tx.execute(
        EXPIRE_DELIVERIES,
        params![
            namespace.as_str(),
            kind,
            name,
            subscription,
            clock.wall_ms,
            budget as i64,
            clock.logical_ms()
        ],
    )
    .map_err(StoreError::Receive)
}

pub(super) fn dead_letter_exhausted_on(
    tx: &Transaction<'_>,
    namespace: &EntityName,
    target: &DeliveryTarget,
    now_ms: i64,
    budget: usize,
) -> Result<usize, StoreError> {
    let (kind, name, subscription) = delivery_target_params(target);
    tx.execute(
        DEAD_LETTER_EXHAUSTED,
        params![
            namespace.as_str(),
            kind,
            name,
            subscription,
            now_ms,
            budget as i64
        ],
    )
    .map_err(StoreError::Receive)
}

#[derive(Clone, Copy)]
enum FailureSource {
    Abandon,
    Expired,
}

impl FailureSource {
    fn reason(self) -> &'static str {
        match self {
            Self::Abandon => "abandoned",
            Self::Expired => "lease_expired",
        }
    }
}

fn transition_failed_on(
    tx: &Transaction<'_>,
    namespace: &EntityName,
    candidate: &FailureCandidate,
    failed_at_ms: i64,
    now_ms: i64,
    source: FailureSource,
) -> Result<FailureDecision, StoreError> {
    let sql_error: fn(rusqlite::Error) -> StoreError = match source {
        FailureSource::Abandon => StoreError::Abandon,
        FailureSource::Expired => StoreError::Receive,
    };
    delivery_id_from_sql(candidate.id)?;
    let attempt_count = u64::try_from(candidate.attempt_count)
        .ok()
        .and_then(NonZeroU64::new)
        .ok_or_else(|| StoreError::invalid_stored_data("deliveries.attempt_count", None))?;
    if candidate.lease_token.len() != 16 {
        return Err(StoreError::invalid_stored_data(
            "deliveries.lease_token",
            None,
        ));
    }
    let decision = candidate
        .policy
        .after_failure(attempt_count, failed_at_ms)
        .map_err(StoreError::Retry)?;
    let (state, available_at, reason, dead_lettered_at) = match decision {
        FailureDecision::RetryAt {
            available_at_unix_ms,
        } => ("available", Some(available_at_unix_ms), None, None),
        FailureDecision::DeadLetter { reason } => {
            ("dead_lettered", None, Some(reason.as_str()), Some(now_ms))
        }
    };
    let affected = tx
        .prepare_cached(TRANSITION_FAILED_DELIVERY)
        .and_then(|mut statement| {
            statement.execute(params![
                state,
                available_at,
                reason,
                dead_lettered_at,
                namespace.as_str(),
                candidate.id,
                candidate.lease_token.as_slice(),
                candidate.lease_expires_at_unix_ms,
                candidate.attempt_count,
            ])
        })
        .map_err(sql_error)?;
    if affected != 1 {
        return Err(StoreError::invalid_stored_data(
            "deliveries.failure_transition",
            None,
        ));
    }
    let finished = match source {
        FailureSource::Abandon => now_ms,
        FailureSource::Expired => candidate.lease_expires_at_unix_ms,
    };
    super::history::fail(
        tx,
        candidate.id,
        candidate.attempt_count,
        finished,
        source.reason(),
        available_at.map(|at| at - failed_at_ms),
    )
    .map_err(sql_error)?;
    Ok(decision)
}
