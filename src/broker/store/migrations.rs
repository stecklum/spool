#[cfg(test)]
use crate::broker::crash_support::{CrashPoint, checkpoint};

use rusqlite::{Connection, TransactionBehavior, params};

use super::{StoreError, administration::Audit, system_time_to_unix_ms};

// user_version counts the scripts already applied, so new migrations go at the end.
pub(super) const MIGRATIONS: &[&str] = &[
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
    include_str!("migrations/017_local_installation.sql"),
    include_str!("migrations/018_scheduled_delivery.sql"),
    include_str!("migrations/019_dead_letter_time_index.sql"),
    include_str!("migrations/020_delivery_pause.sql"),
    include_str!("migrations/021_automatic_retention.sql"),
    include_str!("migrations/022_delivery_history.sql"),
    include_str!("migrations/023_retry_policies.sql"),
    include_str!("migrations/024_consumer_dead_letter.sql"),
];

#[cfg(test)]
pub(in crate::broker) const LATEST_SCHEMA_VERSION: i64 = MIGRATIONS.len() as i64;

const STARTER_POLICY: &str = r#"
version = 1

[[applications]]
namespace = "default"
application = "starter"
publish = ["queue:jobs"]
consume = ["queue:jobs"]
"#;

pub(super) fn check_local_profile(connection: &Connection) -> Result<bool, StoreError> {
    let version: i64 = connection
        .pragma_query_one(None, "user_version")
        .map_err(StoreError::Migration)?;
    if version == 0 {
        let empty = connection
            .query_row(
                "SELECT NOT EXISTS(SELECT 1 FROM sqlite_schema WHERE name NOT LIKE 'sqlite_%')",
                [],
                |row| row.get::<_, bool>(0),
            )
            .map_err(StoreError::Migration)?;
        if empty {
            return Ok(true);
        }
    }
    if version >= 17
        && connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM local_installation WHERE id = 1)",
                [],
                |row| row.get::<_, bool>(0),
            )
            .map_err(StoreError::Migration)?
    {
        return Ok(false);
    }
    Err(StoreError::ExistingInstallationRequiresConfig)
}

pub(super) fn migrate(connection: &mut Connection, local_defaults: bool) -> Result<(), StoreError> {
    let tx = connection
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(StoreError::Migration)?;

    let initialize = local_defaults && check_local_profile(&tx)?;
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
        if initialize {
            tx.execute_batch(
                "INSERT INTO local_installation(id) VALUES (1);
                 INSERT INTO namespaces(name) VALUES ('default');
                 INSERT INTO queues(namespace, name) VALUES ('default', 'jobs');",
            )
            .map_err(StoreError::Migration)?;
            let now = system_time_to_unix_ms(std::time::SystemTime::now())?;
            tx.execute(
                "INSERT INTO auth_policy(revision, document, applied_at_ms) VALUES (1, ?1, ?2)",
                params![STARTER_POLICY, now],
            )
            .map_err(StoreError::Migration)?;
            Audit {
                actor: "system".to_owned(),
                action: "local.installation.initialize",
                target: "default/jobs".to_owned(),
            }
            .write(&tx)?;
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
