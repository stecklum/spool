use std::{collections::HashSet, time::SystemTime};

use rusqlite::{OptionalExtension, TransactionBehavior, params};

use crate::broker::{
    access::{PendingPolicy, Snapshot},
    delivery::DeliveryTarget,
    message::PublishTarget,
};

use super::{
    SqliteMessageStore, StoreError,
    actor::MessageStoreHandle,
    administration::Audit,
    namespaces::require_namespace,
    resources::{require_delivery_target, require_topic},
    system_time_to_unix_ms,
};

impl SqliteMessageStore {
    fn load_access_policy(&self) -> Result<Option<(i64, String)>, StoreError> {
        self.connection
            .query_row(
                "SELECT revision, document FROM auth_policy ORDER BY revision DESC LIMIT 1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(StoreError::Admin)
    }

    fn save_access_policy(
        &mut self,
        expected: i64,
        document: &str,
        policy: &Snapshot,
        audit: &Audit,
    ) -> Result<i64, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::Admin)?;
        let current: i64 = tx
            .query_row(
                "SELECT COALESCE(MAX(revision), 0) FROM auth_policy",
                [],
                |row| row.get(0),
            )
            .map_err(StoreError::Admin)?;
        if current != expected {
            return Err(StoreError::AdminConflict);
        }
        let namespaces: HashSet<_> = policy.namespaces().collect();
        for namespace in namespaces {
            require_namespace(&tx, namespace)?;
        }
        for (identity, grants) in policy.authorization.grants() {
            let namespace = identity.namespace();
            for target in &grants.publish {
                match target {
                    PublishTarget::Queue(name) => {
                        require_delivery_target(
                            &tx,
                            namespace,
                            &DeliveryTarget::Queue(name.clone()),
                        )?;
                    }
                    PublishTarget::Topic(name) => require_topic(&tx, namespace, name)?,
                }
            }
            for target in &grants.consume {
                require_delivery_target(&tx, namespace, target)?;
            }
        }

        let revision = current.checked_add(1).ok_or(StoreError::AdminConflict)?;
        tx.execute(
            "INSERT INTO auth_policy(revision, document, applied_at_ms) VALUES (?1, ?2, ?3)",
            params![
                revision,
                document,
                system_time_to_unix_ms(SystemTime::now())?
            ],
        )
        .map_err(StoreError::Admin)?;
        tx.execute(
            "DELETE FROM auth_policy WHERE revision <= ?1",
            [revision - 50],
        )
        .map_err(StoreError::Admin)?;
        audit.write(&tx)?;
        tx.commit().map_err(StoreError::Admin)?;
        Ok(revision)
    }
}

impl SqliteMessageStore {
    fn local_account(&self) -> Result<(i64, Option<String>), StoreError> {
        self.connection
            .query_row(
                "SELECT generation, password_hash FROM local_installation WHERE id = 1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .map_err(StoreError::Admin)
    }

    fn save_local_password(
        &mut self,
        generation: i64,
        hash: &str,
        audit: &Audit,
    ) -> Result<i64, StoreError> {
        let next = generation.checked_add(1).ok_or(StoreError::AdminConflict)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::Admin)?;
        let updated = tx
            .execute(
                "UPDATE local_installation SET generation=?1, password_hash=?2 WHERE id=1 AND generation=?3",
                params![next, hash, generation],
            )
            .map_err(StoreError::Admin)?;
        if updated != 1 {
            return Err(StoreError::AdminConflict);
        }
        audit.write(&tx)?;
        tx.commit().map_err(StoreError::Admin)?;
        Ok(next)
    }
}

impl MessageStoreHandle {
    pub(in crate::broker) async fn load_access_policy(
        &self,
    ) -> Result<Option<(i64, String)>, StoreError> {
        self.execute_on_worker("load_access_policy", |store| store.load_access_policy())
            .await
    }

    pub(in crate::broker) async fn apply_access_policy(
        &self,
        update: PendingPolicy,
        audit: Audit,
    ) -> Result<i64, StoreError> {
        self.execute_on_worker("apply_access_policy", move |store| {
            update.commit(|expected, document, next| {
                store.save_access_policy(expected, document, next, &audit)
            })
        })
        .await
    }

    pub(in crate::broker) async fn local_account(
        &self,
    ) -> Result<(i64, Option<String>), StoreError> {
        self.execute_on_worker("local_account", |store| store.local_account())
            .await
    }

    pub(in crate::broker) async fn redeem_password_code(
        &self,
        local: crate::broker::access::local::LocalAdmin,
        digest: [u8; 32],
        hash: String,
    ) -> Result<Option<i64>, StoreError> {
        // Recheck the code on the worker. Complete the generation change even if
        // the HTTP client disconnects after the command has been admitted.
        self.execute_on_worker("save_local_password", move |store| {
            local.redeem(digest, hash, |generation, hash, reset| {
                store.save_local_password(
                    generation,
                    hash,
                    &Audit {
                        actor: "local:admin".to_owned(),
                        action: if reset {
                            "admin.password.reset"
                        } else {
                            "admin.password.set"
                        },
                        target: "local admin".to_owned(),
                    },
                )
            })
        })
        .await
    }
}
