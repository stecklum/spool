#[cfg(test)]
use crate::broker::crash_support::{CrashPoint, checkpoint};

use rusqlite::{Connection, TransactionBehavior};

use super::StoreError;

// user_version counts the scripts already applied, so new migrations go at the end.
const MIGRATIONS: &[&str] = &[
    include_str!("migrations/001_initial.sql"),
    include_str!("migrations/002_resources.sql"),
    include_str!("migrations/003_publishing.sql"),
    include_str!("migrations/004_consumption.sql"),
    include_str!("migrations/005_lease_recovery.sql"),
    include_str!("migrations/006_retry_and_ttl.sql"),
    include_str!("migrations/007_namespaces.sql"),
    include_str!("migrations/008_api_keys.sql"),
    include_str!("migrations/009_lease_ownership.sql"),
    include_str!("migrations/010_recovery_indexes.sql"),
    include_str!("migrations/011_retention_indexes.sql"),
    include_str!("migrations/012_administration.sql"),
    include_str!("migrations/013_removed_dead_letters.sql"),
    include_str!("migrations/014_api_key_expiry.sql"),
    include_str!("migrations/015_auth_policy.sql"),
    include_str!("migrations/016_amqp_publish_receipts.sql"),
];

#[cfg(test)]
pub(in crate::broker) const LATEST_SCHEMA_VERSION: i64 = MIGRATIONS.len() as i64;

pub(super) fn migrate(connection: &mut Connection) -> Result<(), StoreError> {
    let tx = connection
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(StoreError::Migration)?;

    let version: i64 = tx
        .pragma_query_one(None, "user_version")
        .map_err(StoreError::Migration)?;

    let pending = usize::try_from(version)
        .ok()
        .and_then(|applied| MIGRATIONS.get(applied..))
        .ok_or(StoreError::UnsupportedSchemaVersion { version })?;

    if !pending.is_empty() {
        for sql in pending {
            tx.execute_batch(sql).map_err(StoreError::Migration)?;
        }
        tx.pragma_update(None, "user_version", MIGRATIONS.len() as i64)
            .map_err(StoreError::Migration)?;
        #[cfg(test)]
        checkpoint(CrashPoint::BeforeMigrationCommit);
    }

    tx.commit().map_err(StoreError::Migration)?;
    #[cfg(test)]
    if !pending.is_empty() {
        checkpoint(CrashPoint::AfterMigrationCommit);
    }
    Ok(())
}
