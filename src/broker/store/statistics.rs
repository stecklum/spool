use std::{
    path::Path,
    time::{Duration, Instant, SystemTime},
};

use rusqlite::{Connection, OpenFlags, params};
use serde::Serialize;
use tokio_util::sync::CancellationToken;

use crate::broker::{operations::monitoring::Target, retry::MAX_ATTEMPTS};

use super::{
    StoreError, delivery_pause::target_clock, delivery_target_params,
    resources::require_delivery_target, system_time_to_unix_ms,
};

const _: () = assert!(MAX_ATTEMPTS == 5);
const SELECT: &str = include_str!("scripts/select_target_statistics.sql");
const OLDEST: &str = "
    SELECT min(m.accepted_at_unix_ms)
    FROM deliveries d JOIN messages m ON m.id = d.message_id
    WHERE d.namespace = ?1 AND d.target_kind = ?2 AND d.target_name = ?3 AND d.subscription_name IS ?4
      AND d.state IN ('available', 'leased')";

#[derive(Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub(in crate::broker) struct DeliveryStatistics {
    available: u64,
    ready: u64,
    ready_after_resume: u64,
    paused: bool,
    delayed: u64,
    scheduled: u64,
    retry_delayed: u64,
    leased: u64,
    expired_leases: u64,
    completed: u64,
    dead_lettered: u64,
    ttl_due: u64,
    pub(in crate::broker) oldest_ready_age_ms: Option<i64>,
    pub(in crate::broker) oldest_pending_age_ms: Option<i64>,
}

impl DeliveryStatistics {
    pub(in crate::broker) fn counts(&self) -> [(&'static str, u64); 11] {
        [
            ("available", self.available),
            ("ready", self.ready),
            ("ready_after_resume", self.ready_after_resume),
            ("delayed", self.delayed),
            ("scheduled", self.scheduled),
            ("retry_delayed", self.retry_delayed),
            ("leased", self.leased),
            ("expired_leases", self.expired_leases),
            ("completed", self.completed),
            ("dead_lettered", self.dead_lettered),
            ("ttl_due", self.ttl_due),
        ]
    }
}

fn target_statistics(
    db: &Connection,
    scope: &Target,
    now: i64,
) -> Result<DeliveryStatistics, StoreError> {
    let clock = target_clock(db, &scope.namespace, &scope.target, now)?;
    let logical_now = clock.logical_ms();
    let (kind, name, subscription) = delivery_target_params(&scope.target);
    let values = params![scope.namespace.as_str(), kind, name, subscription];
    let mut result = db
        .prepare_cached(SELECT)
        .map_err(StoreError::Read)?
        .query_row(
            params![
                scope.namespace.as_str(),
                kind,
                name,
                subscription,
                logical_now,
                now
            ],
            |row| {
                let delayed = row.get::<_, i64>(2)? as u64;
                let scheduled = row.get::<_, i64>(8)? as u64;
                let eligible = row.get::<_, i64>(1)? as u64;
                Ok(DeliveryStatistics {
                    available: row.get::<_, i64>(0)? as u64,
                    ready: if clock.paused { 0 } else { eligible },
                    ready_after_resume: if clock.paused { eligible } else { 0 },
                    paused: clock.paused,
                    delayed,
                    scheduled,
                    retry_delayed: delayed - scheduled,
                    leased: row.get::<_, i64>(3)? as u64,
                    expired_leases: row.get::<_, i64>(4)? as u64,
                    completed: row.get::<_, i64>(5)? as u64,
                    dead_lettered: row.get::<_, i64>(6)? as u64,
                    ttl_due: row.get::<_, i64>(7)? as u64,
                    oldest_ready_age_ms: if clock.paused {
                        None
                    } else {
                        row.get::<_, Option<i64>>(9)?
                            .map(|time| logical_now.saturating_sub(time).max(0))
                    },
                    oldest_pending_age_ms: None,
                })
            },
        )
        .map_err(StoreError::Read)?;
    let accepted: Option<i64> = db
        .prepare_cached(OLDEST)
        .and_then(|mut statement| statement.query_row(values, |row| row.get(0)))
        .map_err(StoreError::Read)?;
    result.oldest_pending_age_ms = accepted.map(|accepted| now.saturating_sub(accepted).max(0));
    Ok(result)
}

pub(in crate::broker) fn sample(
    path: &Path,
    scopes: &[Target],
    shutdown: CancellationToken,
) -> Result<(i64, Vec<DeliveryStatistics>), StoreError> {
    let deadline = Instant::now() + Duration::from_secs(1);
    let stopped = move || shutdown.is_cancelled() || Instant::now() >= deadline;
    let mut db = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .map_err(StoreError::Read)?;
    db.busy_timeout(Duration::from_millis(100))
        .map_err(StoreError::Read)?;
    let interrupted = stopped.clone();
    db.progress_handler(1000, Some(interrupted))
        .map_err(StoreError::Read)?;
    let tx = db.transaction().map_err(StoreError::Read)?;
    let now = system_time_to_unix_ms(SystemTime::now())?;
    let mut targets = Vec::with_capacity(scopes.len());
    for scope in scopes {
        if stopped() {
            return Err(StoreError::StatisticsInterrupted);
        }
        require_delivery_target(&tx, &scope.namespace, &scope.target)?;
        targets.push(target_statistics(&tx, scope, now)?);
    }
    tx.commit().map_err(StoreError::Read)?;
    if stopped() {
        return Err(StoreError::StatisticsInterrupted);
    }
    Ok((now, targets))
}

#[cfg(test)]
#[test]
fn target_statistics_distinguish_physical_and_logical_states() {
    use super::{
        SqliteMessageStore,
        tests::{broker_data_snapshot, message_with_key},
    };
    use crate::broker::{message::PublishTarget, resource::EntityKey};

    let dir = tempfile::tempdir().unwrap();
    let mut store = SqliteMessageStore::open(&dir.path().join("spool.db")).unwrap();
    let scope = Target {
        namespace: "demo".parse().unwrap(),
        target: crate::broker::delivery::DeliveryTarget::Queue("jobs".parse().unwrap()),
    };
    let other = "other".parse().unwrap();
    let target = PublishTarget::Queue("jobs".parse().unwrap());
    for ns in [&scope.namespace, &other] {
        store.create_namespace(ns).unwrap();
        store
            .create_entity(&EntityKey::new(ns.clone(), target.clone()))
            .unwrap();
        for _ in 0..9 {
            store
                .publish(
                    ns,
                    message_with_key(target.clone(), bytes::Bytes::from_static(b"x"), None),
                )
                .unwrap();
        }
    }
    let db = &store.connection;
    db.execute_batch(
        "UPDATE messages SET accepted_at_unix_ms=1000;
         UPDATE messages SET ttl_ms=1000, acceptance_expires_at_unix_ms=2000 WHERE id IN (3, 6, 9);
         UPDATE deliveries SET available_at_unix_ms=1000;
         UPDATE deliveries SET available_at_unix_ms=1200 WHERE id=1;
         UPDATE deliveries SET available_at_unix_ms=4500, attempt_count=1 WHERE id=2;
         UPDATE messages SET scheduled_at_unix_ms=4500 WHERE id=10;
         UPDATE deliveries SET available_at_unix_ms=4500 WHERE id=10;
         UPDATE deliveries SET state='leased', attempt_count=1, lease_token=zeroblob(16),
             lease_expires_at_unix_ms=4500 WHERE id=4;
         UPDATE deliveries SET state='leased', attempt_count=1, lease_token=zeroblob(16),
             lease_expires_at_unix_ms=2000 WHERE id IN (5, 6);
         UPDATE deliveries SET state='completed', attempt_count=1, completed_at_unix_ms=3000 WHERE id=7;
         UPDATE deliveries SET state='dead_lettered', attempt_count=5, dead_letter_reason='max_attempts',
             dead_lettered_at_unix_ms=3000 WHERE id=8;
         UPDATE deliveries SET state='completed', attempt_count=1, completed_at_unix_ms=1500 WHERE id=9;"
    ).unwrap();
    let before = broker_data_snapshot(db);
    let result = target_statistics(db, &scope, 2000).unwrap();
    assert_eq!(
        result.counts(),
        [
            ("available", 3),
            ("ready", 1),
            ("ready_after_resume", 0),
            ("delayed", 1),
            ("scheduled", 0),
            ("retry_delayed", 1),
            ("leased", 3),
            ("expired_leases", 2),
            ("completed", 2),
            ("dead_lettered", 1),
            ("ttl_due", 2),
        ]
    );
    assert_eq!(result.oldest_pending_age_ms, Some(1000));
    let foreign = target_statistics(
        db,
        &Target {
            namespace: other,
            target: scope.target.clone(),
        },
        2000,
    )
    .unwrap();
    assert_eq!(result.oldest_ready_age_ms, Some(800));
    assert_eq!(foreign.counts()[1], ("ready", 8));
    assert_eq!(foreign.counts()[4], ("scheduled", 1));
    assert_eq!(foreign.counts()[5], ("retry_delayed", 0));
    assert_eq!(broker_data_snapshot(db), before);

    db.execute(
        "INSERT INTO delivery_pause_periods
         (namespace,target_kind,target_name,started_at_ms,prior_paused_ms)
         VALUES ('demo','queue','jobs',2000,0)",
        [],
    )
    .unwrap();
    let paused = target_statistics(db, &scope, 30_000).unwrap();
    assert!(paused.paused);
    assert_eq!((paused.ready, paused.ready_after_resume), (0, 1));
    assert_eq!(paused.oldest_ready_age_ms, None);
    assert_eq!(
        (paused.delayed, paused.ttl_due),
        (result.delayed, result.ttl_due)
    );
    assert_eq!(paused.expired_leases, 3);
    assert_eq!(broker_data_snapshot(db), before);
}
