use std::time::{Duration, Instant, SystemTime};

pub(super) mod automatic;
pub(in crate::broker) use automatic::{RetentionPolicy, RetentionUpdate, policies};

use rusqlite::{TransactionBehavior, params};
use serde::Serialize;

use super::{
    EntityName, SqliteMessageStore, StoreError, namespaces::require_namespace,
    system_time_to_unix_ms,
};

const MAX_SCAN: usize = 100;
const MAX_DELIVERIES: usize = 1_000;
const MIN_RETENTION: Duration = Duration::from_secs(7 * 24 * 60 * 60);
const CANDIDATES: &str = include_str!("scripts/select_prune_candidates.sql");

pub(in crate::broker) struct PruneOptions {
    pub(in crate::broker) completed_before_unix_ms: i64,
    pub(in crate::broker) after_message_id: i64,
    pub(in crate::broker) scan_limit: usize,
    pub(in crate::broker) dry_run: bool,
}

#[derive(Default, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(in crate::broker) struct PruneResult {
    dry_run: bool,
    scanned_messages: usize,
    eligible_messages: usize,
    eligible_deliveries: usize,
    deleted_messages: usize,
    deleted_deliveries: usize,
    skipped_oversized_fanouts: usize,
    next_after_message_id: Option<String>,
}

impl SqliteMessageStore {
    pub(in crate::broker) fn prune(
        &mut self,
        namespace: &EntityName,
        options: PruneOptions,
    ) -> Result<PruneResult, StoreError> {
        self.prune_audited(namespace, options, None)
    }

    pub(in crate::broker) fn prune_audited(
        &mut self,
        namespace: &EntityName,
        options: PruneOptions,
        audit: Option<&super::administration::Audit>,
    ) -> Result<PruneResult, StoreError> {
        self.prune_inner(namespace, options, SystemTime::now, audit)
    }

    #[cfg(test)]
    fn prune_at(
        &mut self,
        namespace: &EntityName,
        options: PruneOptions,
        now: impl FnOnce() -> SystemTime,
    ) -> Result<PruneResult, StoreError> {
        self.prune_inner(namespace, options, now, None)
    }

    fn prune_inner(
        &mut self,
        namespace: &EntityName,
        options: PruneOptions,
        now: impl FnOnce() -> SystemTime,
        audit: Option<&super::administration::Audit>,
    ) -> Result<PruneResult, StoreError> {
        let mode = if options.dry_run { "preview" } else { "manual" };
        let started = Instant::now();
        let result = (|| {
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(StoreError::Prune)?;
            let now = system_time_to_unix_ms(now())?;
            let result = prune_page(&tx, namespace, options, now, i64::MAX)?;
            if let Some(audit) = audit {
                audit.write(&tx)?;
            }
            tx.commit().map_err(StoreError::Prune)?;
            Ok(result)
        })();
        self.record_retention(mode, started, &result);
        result
    }

    fn record_retention(
        &self,
        mode: &'static str,
        started: Instant,
        result: &Result<PruneResult, StoreError>,
    ) {
        let labels = &[opentelemetry::KeyValue::new("mode", mode)];
        self.metrics
            .retention_batch_duration
            .record(started.elapsed().as_secs_f64(), labels);
        match result {
            Ok(page) => {
                self.metrics.retention_batches.add(1, labels);
                self.metrics
                    .retention_messages_scanned
                    .add(page.scanned_messages as u64, labels);
                self.metrics
                    .retention_messages_deleted
                    .add(page.deleted_messages as u64, labels);
                self.metrics
                    .retention_deliveries_deleted
                    .add(page.deleted_deliveries as u64, labels);
            }
            Err(error) if error.diagnostic_reason().is_some() => {
                self.metrics.retention_failures.add(1, labels)
            }
            Err(_) => {}
        }
    }
}

fn prune_page(
    tx: &rusqlite::Transaction<'_>,
    namespace: &EntityName,
    options: PruneOptions,
    now: i64,
    high_id: i64,
) -> Result<PruneResult, StoreError> {
    let PruneOptions {
        completed_before_unix_ms: cutoff,
        after_message_id,
        scan_limit,
        dry_run,
    } = options;
    if cutoff < 0 || after_message_id < 0 || !(1..=MAX_SCAN).contains(&scan_limit) {
        return Err(StoreError::InvalidPrune);
    }
    if cutoff > now - MIN_RETENTION.as_millis() as i64 {
        return Err(StoreError::InvalidPrune);
    }
    require_namespace(tx, namespace)?;

    let candidates = tx
        .prepare_cached(CANDIDATES)
        .and_then(|mut statement| {
            statement
                .query_map(
                    params![namespace.as_str(), after_message_id, scan_limit as i64],
                    |row| Ok((row.get::<_, i64>(0)?, row.get::<_, bool>(1)?)),
                )?
                .collect::<rusqlite::Result<Vec<_>>>()
        })
        .map_err(StoreError::Prune)?;
    let mut result = PruneResult {
        dry_run,
        ..Default::default()
    };
    let mut cursor = after_message_id;
    let mut budget_exhausted = false;
    for (id, protected) in candidates {
        if id > high_id {
            break;
        }
        if !protected {
            let (count, ineligible): (usize, usize) = tx.prepare_cached(
                    "SELECT count(*), count(*) FILTER (
                         WHERE state <> 'completed' OR completed_at_unix_ms IS NULL OR completed_at_unix_ms > ?2
                     )
                     FROM (SELECT state, completed_at_unix_ms FROM deliveries WHERE message_id = ?1 LIMIT 1001)").map_err(StoreError::Prune)?.query_row(
                    params![id, cutoff],
                    |row| Ok((row.get::<_, i64>(0)? as usize, row.get::<_, i64>(1)? as usize)),
                ).map_err(StoreError::Prune)?;
            if count > MAX_DELIVERIES {
                result.skipped_oversized_fanouts += 1;
            } else if count != 0 && ineligible == 0 {
                if result.eligible_deliveries + count > MAX_DELIVERIES {
                    budget_exhausted = true;
                    break;
                }
                result.eligible_messages += 1;
                result.eligible_deliveries += count;
                if !dry_run {
                    let deleted = tx
                        .prepare_cached("DELETE FROM deliveries WHERE message_id = ?1")
                        .map_err(StoreError::Prune)?
                        .execute([id])
                        .map_err(StoreError::Prune)?;
                    let messages = tx
                        .prepare_cached("DELETE FROM messages WHERE namespace = ?1 AND id = ?2")
                        .map_err(StoreError::Prune)?
                        .execute(params![namespace.as_str(), id])
                        .map_err(StoreError::Prune)?;
                    if deleted != count || messages != 1 {
                        return Err(StoreError::invalid_stored_data(
                            "retention deletion count",
                            None,
                        ));
                    }
                    result.deleted_deliveries += deleted;
                    result.deleted_messages += messages;
                }
            }
        }
        result.scanned_messages += 1;
        cursor = id;
    }
    if budget_exhausted || (result.scanned_messages == scan_limit && cursor < high_id) {
        result.next_after_message_id = Some(cursor.to_string());
    }
    Ok(result)
}

#[cfg(test)]
mod tests;
