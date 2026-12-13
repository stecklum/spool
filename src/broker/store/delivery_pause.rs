use std::time::SystemTime;

use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};

use crate::broker::{delivery::DeliveryTarget, message::EntityName};

use super::{
    SqliteMessageStore, StoreError, administration::Audit, delivery_target_params,
    resources::require_delivery_target, system_time_to_unix_ms,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(in crate::broker) struct DeliveryState {
    pub paused: bool,
    pub paused_since_ms: Option<i64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::broker) struct DeliveryStateInput {
    pub paused: bool,
}

#[derive(Clone, Copy)]
pub(super) struct TargetClock {
    pub wall_ms: i64,
    pub offset_ms: i64,
    pub paused: bool,
}

impl TargetClock {
    pub(super) fn logical_ms(self) -> i64 {
        self.wall_ms - self.offset_ms
    }

    pub(super) fn to_wall(self, logical_ms: i64) -> i64 {
        logical_ms.saturating_add(self.offset_ms)
    }
}

struct PausePeriod {
    id: i64,
    start: i64,
    end: Option<i64>,
    prior: i64,
}

impl PausePeriod {
    fn offset_at(&self, wall_ms: i64) -> i64 {
        self.prior + (self.end.unwrap_or(wall_ms).min(wall_ms) - self.start)
    }
}

fn last_period(
    connection: &Connection,
    namespace: &EntityName,
    target: &DeliveryTarget,
    at_ms: i64,
) -> Result<Option<PausePeriod>, StoreError> {
    let (kind, name, subscription) = delivery_target_params(target);
    connection
        .prepare_cached(
            "SELECT id, started_at_ms, resumed_at_ms, prior_paused_ms
             FROM delivery_pause_periods
             WHERE namespace=?1 AND target_kind=?2 AND target_name=?3
               AND subscription_name IS ?4 AND started_at_ms<=?5
             ORDER BY started_at_ms DESC, id DESC LIMIT 1",
        )
        .and_then(|mut statement| {
            statement
                .query_row(
                    params![namespace.as_str(), kind, name, subscription, at_ms],
                    |row| {
                        Ok(PausePeriod {
                            id: row.get(0)?,
                            start: row.get(1)?,
                            end: row.get(2)?,
                            prior: row.get(3)?,
                        })
                    },
                )
                .optional()
        })
        .map_err(StoreError::Read)
}

pub(super) fn offset_at(
    connection: &Connection,
    namespace: &EntityName,
    target: &DeliveryTarget,
    wall_ms: i64,
) -> Result<i64, StoreError> {
    Ok(last_period(connection, namespace, target, wall_ms)?
        .map_or(0, |period| period.offset_at(wall_ms)))
}

pub(super) fn target_clock(
    connection: &Connection,
    namespace: &EntityName,
    target: &DeliveryTarget,
    wall_ms: i64,
) -> Result<TargetClock, StoreError> {
    let period = last_period(connection, namespace, target, i64::MAX)?;
    let paused = period.as_ref().is_some_and(|period| period.end.is_none());
    let offset_ms = match period {
        Some(period) if period.start <= wall_ms => period.offset_at(wall_ms),
        Some(_) => offset_at(connection, namespace, target, wall_ms)?,
        None => 0,
    };
    Ok(TargetClock {
        wall_ms,
        offset_ms,
        paused,
    })
}

pub(in crate::broker) fn delivery_state_on(
    connection: &Connection,
    namespace: &EntityName,
    target: &DeliveryTarget,
) -> Result<DeliveryState, StoreError> {
    require_delivery_target(connection, namespace, target)?;
    let (kind, name, subscription) = delivery_target_params(target);
    read_delivery_state(connection, namespace.as_str(), kind, name, subscription)
        .map_err(StoreError::Read)
}

pub(in crate::broker) fn read_delivery_state(
    db: &Connection,
    namespace: &str,
    kind: &str,
    name: &str,
    subscription: Option<&str>,
) -> rusqlite::Result<DeliveryState> {
    let paused_since_ms = db
        .prepare_cached(
            "SELECT CASE WHEN resumed_at_ms IS NULL THEN started_at_ms END
             FROM delivery_pause_periods
             WHERE namespace=?1 AND target_kind=?2 AND target_name=?3 AND subscription_name IS ?4
             ORDER BY started_at_ms DESC, id DESC LIMIT 1",
        )?
        .query_row(params![namespace, kind, name, subscription], |row| {
            row.get::<_, Option<i64>>(0)
        })
        .optional()?
        .flatten();
    Ok(DeliveryState {
        paused: paused_since_ms.is_some(),
        paused_since_ms,
    })
}

fn state_from_period(period: Option<&PausePeriod>) -> DeliveryState {
    let paused_since_ms = period
        .filter(|period| period.end.is_none())
        .map(|period| period.start);
    DeliveryState {
        paused: paused_since_ms.is_some(),
        paused_since_ms,
    }
}

impl SqliteMessageStore {
    pub(in crate::broker) fn delivery_state(
        &self,
        namespace: &EntityName,
        target: &DeliveryTarget,
    ) -> Result<DeliveryState, StoreError> {
        delivery_state_on(&self.connection, namespace, target)
    }

    pub(in crate::broker) fn set_delivery_state(
        &mut self,
        namespace: &EntityName,
        target: &DeliveryTarget,
        paused: bool,
        audit: &Audit,
    ) -> Result<(DeliveryState, bool), StoreError> {
        self.set_delivery_state_with_clock(namespace, target, paused, audit, SystemTime::now)
    }

    fn set_delivery_state_with_clock(
        &mut self,
        namespace: &EntityName,
        target: &DeliveryTarget,
        paused: bool,
        audit: &Audit,
        now: impl FnOnce() -> SystemTime,
    ) -> Result<(DeliveryState, bool), StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::Admin)?;
        require_delivery_target(&tx, namespace, target)?;
        let period = last_period(&tx, namespace, target, i64::MAX)?;
        let current = state_from_period(period.as_ref());
        if current.paused == paused {
            return Ok((current, false));
        }
        let now_ms = system_time_to_unix_ms(now())?;
        if period
            .as_ref()
            .is_some_and(|previous| now_ms < previous.end.unwrap_or(previous.start))
        {
            return Err(StoreError::AdminConflict);
        }
        if paused {
            let (kind, name, subscription) = delivery_target_params(target);
            let prior = period.map_or(0, |previous| previous.offset_at(now_ms));
            tx.execute(
                "INSERT INTO delivery_pause_periods
                 (namespace,target_kind,target_name,subscription_name,started_at_ms,prior_paused_ms)
                 VALUES (?1,?2,?3,?4,?5,?6)",
                params![namespace.as_str(), kind, name, subscription, now_ms, prior],
            )
            .map_err(StoreError::Admin)?;
        } else {
            let period = period.ok_or(StoreError::AdminConflict)?;
            tx.execute(
                "UPDATE delivery_pause_periods SET resumed_at_ms=?1 WHERE id=?2",
                params![now_ms, period.id],
            )
            .map_err(StoreError::Admin)?;
        }
        audit.write(&tx)?;
        tx.commit().map_err(StoreError::Admin)?;
        Ok((
            DeliveryState {
                paused,
                paused_since_ms: paused.then_some(now_ms),
            },
            true,
        ))
    }
}

#[cfg(test)]
mod tests;
