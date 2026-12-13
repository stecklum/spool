use std::sync::atomic::Ordering;

use rusqlite::{Connection, OptionalExtension, Row};
use serde::Deserialize;

use super::*;
use crate::broker::store::administration::Audit;

const DAY_MS: i64 = 86_400_000;
const REST_MS: i64 = 15 * 60_000;

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(in crate::broker) struct RetentionPolicy {
    namespace: String,
    pub enabled: bool,
    pub retention_days: u32,
    pub revision: i64,
    next_run_ms: Option<i64>,
    cutoff_ms: Option<i64>,
    scanned: i64,
    deleted_messages: i64,
    deleted_deliveries: i64,
    oversized: i64,
    last_scan_ms: Option<i64>,
    last_deletion_ms: Option<i64>,
    last_error: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(in crate::broker) struct RetentionUpdate {
    pub enabled: bool,
    pub retention_days: u32,
    pub expected_revision: i64,
}

const SELECT: &str = "SELECT namespace, enabled, retention_days, revision,
    nullif(next_run_ms,0), cutoff_ms, scanned, deleted_messages, deleted_deliveries,
    oversized, last_scan_ms, last_deletion_ms, last_error FROM automatic_retention";

fn policy(row: &Row<'_>) -> rusqlite::Result<RetentionPolicy> {
    Ok(RetentionPolicy {
        namespace: row.get(0)?,
        enabled: row.get(1)?,
        retention_days: row.get(2)?,
        revision: row.get(3)?,
        next_run_ms: row.get(4)?,
        cutoff_ms: row.get(5)?,
        scanned: row.get(6)?,
        deleted_messages: row.get(7)?,
        deleted_deliveries: row.get(8)?,
        oversized: row.get(9)?,
        last_scan_ms: row.get(10)?,
        last_deletion_ms: row.get(11)?,
        last_error: row.get(12)?,
    })
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(in crate::broker) struct RetentionPage {
    items: Vec<RetentionPolicy>,
    next_after: Option<String>,
}

pub(in crate::broker::store) fn policies(
    db: &Connection,
    after: &str,
    allowed: Option<String>,
) -> rusqlite::Result<RetentionPage> {
    let mut statement = db.prepare(&format!(
        "{SELECT} WHERE namespace > ?1 AND
        (?2 IS NULL OR namespace IN (SELECT value FROM json_each(?2))) ORDER BY namespace LIMIT 101"
    ))?;
    let mut items = statement
        .query_map(params![after, allowed], policy)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let next = if items.len() > 100 {
        items.pop();
        items.last().map(|item| item.namespace.clone())
    } else {
        None
    };
    Ok(RetentionPage {
        items,
        next_after: next,
    })
}

fn read(db: &Connection, namespace: &EntityName) -> Result<RetentionPolicy, StoreError> {
    db.query_row(
        &format!("{SELECT} WHERE namespace=?1"),
        [namespace.as_str()],
        policy,
    )
    .optional()
    .map_err(StoreError::Prune)?
    .ok_or(StoreError::NamespaceNotFound)
}

pub(in crate::broker::store) fn enabled_count(db: &Connection) -> Result<u64, StoreError> {
    db.query_row(
        "SELECT count(*) FROM automatic_retention WHERE enabled=1",
        [],
        |row| row.get::<_, i64>(0).map(|count| count as u64),
    )
    .map_err(StoreError::Prune)
}

impl SqliteMessageStore {
    pub(in crate::broker::store) fn retention_policy(
        &self,
        namespace: &EntityName,
    ) -> Result<RetentionPolicy, StoreError> {
        read(&self.connection, namespace)
    }

    pub(in crate::broker::store) fn configure_retention(
        &mut self,
        namespace: &EntityName,
        input: RetentionUpdate,
        actor: String,
    ) -> Result<RetentionPolicy, StoreError> {
        self.configure_retention_at(namespace, input, actor, SystemTime::now)
    }

    pub(super) fn configure_retention_at(
        &mut self,
        namespace: &EntityName,
        input: RetentionUpdate,
        actor: String,
        now: impl FnOnce() -> SystemTime,
    ) -> Result<RetentionPolicy, StoreError> {
        if input.retention_days < 7 || input.expected_revision < 0 {
            return Err(StoreError::InvalidPrune);
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::Prune)?;
        let current = read(&tx, namespace)?;
        if current.revision != input.expected_revision {
            return Err(StoreError::AdminConflict);
        }
        if current.enabled == input.enabled && current.retention_days == input.retention_days {
            return Ok(current);
        }
        // Join the end of the due queue, including on repeated policy edits.
        // On conflict SQLite allocates excluded.revision via AUTOINCREMENT.
        let due = if input.enabled {
            system_time_to_unix_ms(now())?
        } else {
            0
        };
        tx.execute(
            "INSERT INTO automatic_retention(namespace,enabled,retention_days,next_run_ms)
            VALUES (?1,?2,?3,?4) ON CONFLICT(namespace) DO UPDATE SET
            enabled=excluded.enabled, retention_days=excluded.retention_days, revision=excluded.revision,
            next_run_ms=excluded.next_run_ms, cutoff_ms=NULL, high_id=NULL, cursor_id=0, scanned=0, oversized=0,
            failures=0, last_error=NULL",
            params![namespace.as_str(), input.enabled, input.retention_days, due],
        )
        .map_err(StoreError::Prune)?;
        let updated = read(&tx, namespace)?;
        Audit {
            actor,
            action: if input.enabled {
                "retention.enable"
            } else {
                "retention.disable"
            },
            target: format!(
                "{} days={} revision={}",
                namespace.as_str(),
                input.retention_days,
                updated.revision
            ),
        }
        .write(&tx)?;
        let count = enabled_count(&tx)?;
        tx.commit().map_err(StoreError::Prune)?;
        self.retention_enabled.store(count, Ordering::Relaxed);
        Ok(updated)
    }

    // The due index rotates active scans by moving each successful page behind
    // all waiting peers. Idle ticks never take a write lock.
    pub(in crate::broker::store) fn retention_tick(&mut self, now: i64) -> Result<(), StoreError> {
        let due = self
            .connection
            .query_row(
                "SELECT namespace, revision, failures FROM automatic_retention
             WHERE enabled=1 AND next_run_ms<=?1 ORDER BY next_run_ms,revision LIMIT 1",
                [now],
                |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, i64>(1)?,
                        r.get::<_, u32>(2)?,
                    ))
                },
            )
            .optional()
            .map_err(StoreError::Prune)?;
        let Some((name, revision, failures)) = due else {
            return Ok(());
        };
        let namespace = name
            .parse()
            .map_err(|_| StoreError::invalid_stored_data("automatic_retention.namespace", None))?;
        let started = Instant::now();
        let result = self.automatic_page(&namespace, revision, now);
        self.record_retention("automatic", started, &result);
        match result {
            Ok(page) => {
                if failures > 0 {
                    tracing::info!(namespace = name, "broker retention recovered");
                }
                if page.deleted_messages > 0 || page.skipped_oversized_fanouts > 0 {
                    tracing::info!(
                        namespace = name,
                        scanned = page.scanned_messages,
                        messages = page.deleted_messages,
                        deliveries = page.deleted_deliveries,
                        oversized = page.skipped_oversized_fanouts,
                        "broker retention batch committed"
                    );
                }
            }
            Err(error) => {
                // The failed transaction has rolled back, including its cursor.
                let reason = error.diagnostic_reason().unwrap_or("retention");
                let retry_ms = (2_000_i64 << failures.min(8)).min(300_000);
                self.connection.execute("UPDATE automatic_retention SET last_error=?3, failures=failures+1, next_run_ms=?4
                    WHERE namespace=?1 AND revision=?2 AND enabled=1",params![name,revision,reason,now+retry_ms]).map_err(StoreError::Prune)?;
                tracing::warn!(
                    namespace = name,
                    reason,
                    retry_ms,
                    "broker retention batch failed"
                );
            }
        }
        Ok(())
    }

    fn automatic_page(
        &mut self,
        namespace: &EntityName,
        revision: i64,
        now: i64,
    ) -> Result<PruneResult, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::Prune)?;
        let name = namespace.as_str();
        let (days, cutoff, high_id, cursor): (u32, Option<i64>, Option<i64>, i64) = tx
            .query_row(
                "SELECT retention_days,cutoff_ms,high_id,cursor_id FROM automatic_retention
             WHERE namespace=?1 AND enabled=1 AND revision=?2 AND next_run_ms<=?3",
                params![name, revision, now],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .map_err(StoreError::Prune)?;
        let high_id = match high_id {
            Some(id) => id,
            None => tx
                .query_row(
                    "SELECT coalesce(max(id),0) FROM messages WHERE namespace=?1",
                    [name],
                    |r| r.get(0),
                )
                .map_err(StoreError::Prune)?,
        };
        let cutoff = cutoff.unwrap_or(now - i64::from(days) * DAY_MS);
        let page = if cutoff < 0 {
            PruneResult::default()
        } else {
            prune_page(
                &tx,
                namespace,
                PruneOptions {
                    completed_before_unix_ms: cutoff,
                    after_message_id: cursor,
                    scan_limit: MAX_SCAN,
                    dry_run: false,
                    preview_token: None,
                },
                now,
                Some(high_id),
            )?
        };
        let next = page
            .next_after_message_id
            .as_deref()
            .map(str::parse::<i64>)
            .transpose()
            .map_err(|_| StoreError::invalid_stored_data("retention cursor", None))?;
        tx.execute(
            "UPDATE automatic_retention SET
            next_run_ms=?2, cutoff_ms=?3, high_id=?4, cursor_id=coalesce(?5,0),
            scanned=CASE WHEN cutoff_ms IS NULL THEN ?6 ELSE scanned+?6 END,
            deleted_messages=deleted_messages+?7, deleted_deliveries=deleted_deliveries+?8,
            oversized=CASE WHEN cutoff_ms IS NULL THEN ?9 ELSE oversized+?9 END,
            last_scan_ms=CASE WHEN ?5 IS NULL THEN ?10 ELSE last_scan_ms END,
            last_deletion_ms=CASE WHEN ?7>0 THEN ?10 ELSE last_deletion_ms END,
            failures=0,last_error=NULL WHERE namespace=?1",
            params![
                name,
                if next.is_some() { now } else { now + REST_MS },
                next.map(|_| cutoff),
                next.map(|_| high_id),
                next,
                page.scanned_messages as i64,
                page.deleted_messages as i64,
                page.deleted_deliveries as i64,
                page.skipped_oversized_fanouts as i64,
                now
            ],
        )
        .map_err(StoreError::Prune)?;
        tx.commit().map_err(StoreError::Prune)?;
        Ok(page)
    }
}
