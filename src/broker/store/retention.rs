use std::time::{Duration, SystemTime};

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
        let PruneOptions {
            completed_before_unix_ms: cutoff,
            after_message_id,
            scan_limit,
            dry_run,
        } = options;
        if cutoff < 0 || after_message_id < 0 || !(1..=MAX_SCAN).contains(&scan_limit) {
            return Err(StoreError::InvalidPrune);
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::Prune)?;
        let now = system_time_to_unix_ms(now())?;
        if cutoff > now - MIN_RETENTION.as_millis() as i64 {
            return Err(StoreError::InvalidPrune);
        }
        require_namespace(&tx, namespace)?;

        let candidates = tx
            .prepare(CANDIDATES)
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
            if !protected {
                let (count, ineligible): (usize, usize) = tx.query_row(
                    "SELECT count(*), count(*) FILTER (
                         WHERE state <> 'completed' OR completed_at_unix_ms IS NULL OR completed_at_unix_ms > ?2
                     )
                     FROM (SELECT state, completed_at_unix_ms FROM deliveries WHERE message_id = ?1 LIMIT 1001)",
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
                            .execute("DELETE FROM deliveries WHERE message_id = ?1", [id])
                            .map_err(StoreError::Prune)?;
                        let messages = tx
                            .execute(
                                "DELETE FROM messages WHERE namespace = ?1 AND id = ?2",
                                params![namespace.as_str(), id],
                            )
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
        if budget_exhausted || result.scanned_messages == scan_limit {
            result.next_after_message_id = Some(cursor.to_string());
        }
        if let Some(audit) = audit {
            audit.write(&tx)?;
        }
        tx.commit().map_err(StoreError::Prune)?;
        Ok(result)
    }
}

#[cfg(test)]
mod tests;
