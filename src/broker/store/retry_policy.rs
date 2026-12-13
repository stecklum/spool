use std::time::SystemTime;

use rusqlite::{Connection, Row, TransactionBehavior, params};
use serde::Serialize;

use super::{
    SqliteMessageStore, StoreError, actor::MessageStoreHandle, administration::Audit,
    delivery_target_params, resources::require_delivery_target, system_time_to_unix_ms,
};
use crate::broker::{delivery::DeliveryTarget, message::EntityName, retry::RetryPolicy};

pub(super) fn from_row(row: &Row<'_>, offset: usize) -> rusqlite::Result<RetryPolicy> {
    RetryPolicy::new(
        row.get(offset)?,
        row.get(offset + 1)?,
        row.get(offset + 2)?,
        row.get(offset + 3)?,
    )
    .map_err(|_| rusqlite::Error::InvalidQuery)
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(in crate::broker) struct RetrySettings {
    initial_delay_ms: i64,
    multiplier: f64,
    max_delay_ms: i64,
    max_attempts: u8,
}

impl From<RetryPolicy> for RetrySettings {
    fn from(policy: RetryPolicy) -> Self {
        let (initial_delay_ms, tenths, max_delay_ms, max_attempts) = policy.values();
        Self {
            initial_delay_ms,
            multiplier: f64::from(tenths) / f64::from(crate::broker::retry::MULTIPLIER_SCALE),
            max_delay_ms,
            max_attempts,
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(in crate::broker) struct PolicyView {
    revision: i64,
    source: &'static str,
    updated_at_ms: Option<i64>,
    #[serde(flatten)]
    settings: RetrySettings,
    retry_schedule_ms: Vec<i64>,
    total_retry_delay_ms: i64,
    applies_to: &'static str,
}

fn read(
    db: &Connection,
    namespace: &EntityName,
    target: &DeliveryTarget,
) -> Result<PolicyView, StoreError> {
    require_delivery_target(db, namespace, target)?;
    let (kind, name, subscription) = delivery_target_params(target);
    db.query_row(
        "SELECT revision, custom, updated_at_ms, initial_delay_ms, multiplier_tenths, max_delay_ms, max_attempts
         FROM retry_policies
         WHERE namespace = ?1 AND target_kind = ?2 AND target_name = ?3
           AND coalesce(subscription_name, '') = coalesce(?4, '')",
        params![namespace.as_str(), kind, name, subscription],
        |row| {
            let policy = from_row(row, 3)?;
            let schedule = policy.schedule();
            Ok(PolicyView {
                revision: row.get(0)?,
                source: if row.get::<_, bool>(1)? { "custom" } else { "default" },
                updated_at_ms: row.get(2)?,
                settings: policy.into(),
                total_retry_delay_ms: schedule.iter().sum(),
                retry_schedule_ms: schedule,
                applies_to: "new_deliveries",
            })
        },
    )
    .map_err(StoreError::Read)
}

impl SqliteMessageStore {
    pub(super) fn change_retry_policy(
        &mut self,
        namespace: &EntityName,
        target: &DeliveryTarget,
        policy: Option<RetryPolicy>,
        expected: i64,
        actor: String,
    ) -> Result<PolicyView, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::Admin)?;
        let current = read(&tx, namespace, target)?;
        if current.revision != expected {
            return Err(StoreError::AdminConflict);
        }
        let (kind, name, subscription) = delivery_target_params(target);
        let (initial, factor, maximum, attempts) = policy.unwrap_or_default().values();
        let now = system_time_to_unix_ms(SystemTime::now())?;
        tx.execute("DELETE FROM retry_policies WHERE revision=?1", [expected])
            .map_err(StoreError::Admin)?;
        tx.execute(
            "INSERT INTO retry_policies(namespace,target_kind,target_name,subscription_name,
            custom,initial_delay_ms,multiplier_tenths,max_delay_ms,max_attempts,updated_at_ms)
            VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)",
            params![
                namespace.as_str(),
                kind,
                name,
                subscription,
                policy.is_some(),
                initial,
                factor,
                maximum,
                attempts,
                now
            ],
        )
        .map_err(StoreError::Admin)?;
        let resource = match subscription {
            Some(sub) => format!("subscription:{name}/{sub}"),
            None => format!("queue:{name}"),
        };
        let audit = Audit {
            actor,
            target: format!("{}/{}", namespace.as_str(), resource),
            action: if policy.is_some() {
                "retry.set"
            } else {
                "retry.reset"
            },
        };
        audit.write(&tx)?;
        let saved = read(&tx, namespace, target)?;
        tx.commit().map_err(StoreError::Admin)?;
        tracing::info!(
            action = audit.action,
            target_resource = %audit.target,
            revision = saved.revision,
            attempts,
            "Delivery retry policy changed"
        );
        Ok(saved)
    }
}

impl MessageStoreHandle {
    pub(in crate::broker) async fn retry_policy(
        &self,
        namespace: EntityName,
        target: DeliveryTarget,
    ) -> Result<PolicyView, StoreError> {
        self.execute_on_worker("retry_policy", move |store| {
            read(&store.connection, &namespace, &target)
        })
        .await
    }

    pub(in crate::broker) async fn configure_retry(
        &self,
        namespace: EntityName,
        target: DeliveryTarget,
        policy: Option<RetryPolicy>,
        expected: i64,
        actor: String,
    ) -> Result<PolicyView, StoreError> {
        self.execute_on_worker("configure_retry", move |store| {
            store.change_retry_policy(&namespace, &target, policy, expected, actor)
        })
        .await
    }
}

#[cfg(test)]
impl SqliteMessageStore {
    pub(super) fn set_test_retry(
        &mut self,
        ns: &EntityName,
        target: &DeliveryTarget,
        policy: RetryPolicy,
    ) {
        let rev = read(&self.connection, ns, target).unwrap().revision;
        self.change_retry_policy(ns, target, Some(policy), rev, "test".into())
            .unwrap();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::broker::{message::PublishTarget, resource::EntityKey};

    #[test]
    fn retry_revisions_fence_recreated_targets_and_audit_failure_rolls_back() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = SqliteMessageStore::open(&dir.path().join("store.db")).unwrap();
        let ns = "demo".parse().unwrap();
        store.create_namespace(&ns).unwrap();
        let queue = EntityKey::new(ns.clone(), PublishTarget::Queue("jobs".parse().unwrap()));
        let target = DeliveryTarget::Queue("jobs".parse().unwrap());
        store.create_entity(&queue).unwrap();
        let old = read(&store.connection, &ns, &target).unwrap();
        store
            .connection
            .execute_batch("DELETE FROM queues;")
            .unwrap();
        store.create_entity(&queue).unwrap();
        let current = read(&store.connection, &ns, &target).unwrap();
        assert_ne!(old.revision, current.revision);
        assert!(matches!(
            store.change_retry_policy(&ns, &target, None, old.revision, "test".into()),
            Err(StoreError::AdminConflict)
        ));
        store
            .connection
            .execute_batch(
                "CREATE TEMP TRIGGER fail_retry_audit BEFORE INSERT ON admin_audit
            BEGIN SELECT RAISE(ABORT,'audit unavailable'); END;",
            )
            .unwrap();
        let policy = RetryPolicy::new(7000, 10, 7000, 2).unwrap();
        assert!(
            store
                .change_retry_policy(&ns, &target, Some(policy), current.revision, "test".into())
                .is_err()
        );
        let unchanged = read(&store.connection, &ns, &target).unwrap();
        assert_eq!(current.revision, unchanged.revision);
        assert_eq!(unchanged.source, "default");
    }
}
