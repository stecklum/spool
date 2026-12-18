use std::{
    path::Path,
    time::{Duration, Instant, SystemTime},
};

use rusqlite::{Connection, OpenFlags};
use serde::Serialize;
use tokio_util::sync::CancellationToken;

use crate::broker::operations::monitoring::Target;

use super::{
    StoreError,
    delivery_pause::target_clock,
    delivery_target_params,
    projection::{self, DeliveryCounts},
    resources::require_delivery_target,
    system_time_to_unix_ms,
};

#[derive(Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub(in crate::broker) struct DeliveryStatistics {
    #[serde(flatten)]
    pub(in crate::broker) counts: DeliveryCounts,
    paused: bool,
    pub(in crate::broker) oldest_pending_age_ms: Option<i64>,
}

fn target_statistics(
    db: &Connection,
    scope: &Target,
    now: i64,
) -> Result<DeliveryStatistics, StoreError> {
    let clock = target_clock(db, &scope.namespace, &scope.target, now)?;
    let (kind, name, subscription) = delivery_target_params(&scope.target);
    let sample = projection::target_counts(
        db,
        scope.namespace.as_str(),
        kind,
        name,
        subscription,
        clock,
    )
    .map_err(StoreError::Read)?;
    Ok(DeliveryStatistics {
        counts: sample.counts,
        paused: clock.paused,
        oldest_pending_age_ms: sample.oldest_ms,
    })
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
         UPDATE deliveries SET available_at_unix_ms=1200, attempt_count=6, retry_max_attempts=10 WHERE id=1;
         UPDATE deliveries SET available_at_unix_ms=4500, attempt_count=6, retry_max_attempts=10 WHERE id=2;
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
    let filter = crate::broker::scope::Scope {
        namespace: Some("demo".into()),
        kind: Some("queue".into()),
        name: Some("jobs".into()),
        subscription: None,
    };
    let live = projection::scope_counts(db, 2000, &filter).unwrap();
    assert_eq!(live.counts, result.counts);
    assert_eq!(live.oldest_ms, result.oldest_pending_age_ms);
    let catalog = || serde_json::json!(projection::catalog_counts(db, &filter).unwrap());
    assert_eq!(
        catalog(),
        serde_json::json!({"pending":6, "deadLettered":1})
    );
    assert_eq!(
        result.counts.by_state(),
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
            ("ordering_blocked", 0),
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
    assert_eq!(result.counts.oldest_ready_age_ms, Some(800));
    assert_eq!(foreign.counts.by_state()[1], ("ready", 8));
    assert_eq!(foreign.counts.by_state()[4], ("scheduled", 1));
    assert_eq!(foreign.counts.by_state()[5], ("retry_delayed", 0));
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
    assert_eq!(
        catalog(),
        serde_json::json!({"pending":6, "deadLettered":1})
    );
    assert_eq!(
        projection::scope_counts(db, 30_000, &filter)
            .unwrap()
            .counts,
        paused.counts
    );
    assert_eq!(
        (paused.counts.ready, paused.counts.ready_after_resume),
        (0, 1)
    );
    assert_eq!(paused.counts.oldest_ready_age_ms, None);
    assert_eq!(
        (paused.counts.delayed, paused.counts.ttl_due),
        (result.counts.delayed, result.counts.ttl_due)
    );
    assert_eq!(paused.counts.expired_leases, 3);
    assert_eq!(broker_data_snapshot(db), before);
}
