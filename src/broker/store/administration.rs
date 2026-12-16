use std::time::SystemTime;

use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};

use crate::broker::{
    delivery::DeliveryTarget,
    message::{EntityName, MessageHeaders, MessageMetadata, NewMessage},
    publish::{PublishOutcome, PublishReceipt},
    resource::{SubscriptionDefinition, SubscriptionKey},
    scope::NamespaceAccess,
};

use super::{
    SqliteMessageStore, StoreError,
    actor::{Availability, MessageStoreHandle},
    get_message_on, insert_message_on, message_id_from_sql, message_id_to_sql,
    publish::insert_deliveries,
    system_time_to_unix_ms,
};

pub(in crate::broker) struct Audit {
    pub actor: String,
    pub action: &'static str,
    pub target: String,
}

impl Audit {
    pub(super) fn write(&self, tx: &Connection) -> Result<(), StoreError> {
        tx.execute(
            "INSERT INTO admin_audit(time_ms, actor, action, target) VALUES (?1,?2,?3,?4)",
            params![
                system_time_to_unix_ms(SystemTime::now())?,
                self.actor,
                self.action,
                self.target
            ],
        )
        .map_err(StoreError::Admin)?;
        Ok(())
    }
}

#[derive(Clone, Copy, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub(in crate::broker) enum ResourceKind {
    Namespace,
    Queue,
    Topic,
    Subscription,
}

impl ResourceKind {
    pub(in crate::broker) fn label(self) -> &'static str {
        match self {
            Self::Namespace => "namespace",
            Self::Queue => "queue",
            Self::Topic => "topic",
            Self::Subscription => "subscription",
        }
    }
}

pub(in crate::broker) struct Resource {
    pub kind: ResourceKind,
    pub namespace: EntityName,
    pub name: EntityName,
    pub topic: Option<EntityName>,
}

impl SqliteMessageStore {
    pub(super) fn audit(&self, audit: &Audit) -> Result<(), StoreError> {
        audit.write(&self.connection)
    }

    pub(super) fn resource(
        &mut self,
        resource: Resource,
        filters: Vec<String>,
        replace: bool,
        remove: bool,
        audit: &Audit,
    ) -> Result<(), StoreError> {
        let ns = resource.namespace.as_str();
        let name = resource.name.as_str();
        let topic = resource
            .topic
            .as_ref()
            .map(EntityName::as_str)
            .unwrap_or("");
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::Admin)?;
        if resource.kind != ResourceKind::Namespace {
            super::namespaces::require_namespace(&tx, &resource.namespace)?;
        }
        let count = if remove {
            delete_resource(&tx, &resource)?
        } else {
            match resource.kind {
                ResourceKind::Namespace => tx.execute(include_str!("scripts/create_namespace.sql"), [ns]),
                ResourceKind::Queue => tx.execute(include_str!("scripts/insert_queue.sql"), params![ns,name]),
                ResourceKind::Topic => tx.execute(include_str!("scripts/insert_topic.sql"), params![ns,name]),
                ResourceKind::Subscription => {
                    let topic_name = resource.topic.clone().ok_or(StoreError::TopicNotFound)?;
                    let key = SubscriptionKey::new(resource.namespace.clone(), topic_name, resource.name.clone());
                    let definition = SubscriptionDefinition::try_new(key, filters).map_err(StoreError::Resource)?;
                    let count = if replace {
                        if !exists(&tx, "SELECT EXISTS(SELECT 1 FROM subscriptions WHERE namespace=?1 AND topic_name=?2 AND name=?3)", params![ns,topic,name])? {
                            return Err(StoreError::TargetNotFound);
                        }
                        tx.execute("DELETE FROM subscription_filters WHERE namespace=?1 AND topic_name=?2 AND subscription_name=?3", params![ns,topic,name]).map_err(StoreError::Admin)?;
                        1
                    } else {
                        if !exists(&tx, "SELECT EXISTS(SELECT 1 FROM topics WHERE namespace=?1 AND name=?2)", params![ns,topic])? {
                            return Err(StoreError::TopicNotFound);
                        }
                        tx.execute(include_str!("scripts/insert_subscription.sql"), params![ns,topic,name]).map_err(StoreError::Admin)?
                    };
                    if count == 1 {
                        for (position, pattern) in definition.patterns().iter().enumerate() {
                            tx.execute(include_str!("scripts/insert_subscription_filter.sql"), params![ns,topic,name,position as i64,pattern.to_string()]).map_err(StoreError::Admin)?;
                        }
                    }
                    Ok(count)
                }
            }.map_err(StoreError::Admin)?
        };
        if count == 0 {
            return Err(if remove {
                StoreError::TargetNotFound
            } else {
                StoreError::ResourceAlreadyExists
            });
        }
        audit.write(&tx)?;
        let remaining = (remove && resource.kind == ResourceKind::Namespace)
            .then(|| super::retention::automatic::enabled_count(&tx))
            .transpose()?;
        tx.commit().map_err(StoreError::Admin)?;
        if let Some(count) = remaining {
            self.retention_enabled
                .store(count, std::sync::atomic::Ordering::Relaxed);
        }
        Ok(())
    }

    pub(super) fn set_role(
        &mut self,
        issuer: &str,
        subject: &str,
        role: Option<&str>,
        audit: &Audit,
    ) -> Result<(), StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::Admin)?;
        match role {
            Some(role) => tx.execute(
                "INSERT INTO admin_roles(issuer,subject,role) VALUES (?1,?2,?3)
                 ON CONFLICT(issuer,subject) DO UPDATE SET role=excluded.role",
                params![issuer, subject, role],
            ),
            None => tx.execute(
                "DELETE FROM admin_roles WHERE issuer=?1 AND subject=?2",
                params![issuer, subject],
            ),
        }
        .map_err(StoreError::Admin)?;
        audit.write(&tx)?;
        tx.commit().map_err(StoreError::Admin)
    }

    pub(super) fn save_config(
        &mut self,
        expected: i64,
        document: &str,
        audit: &Audit,
    ) -> Result<i64, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::Admin)?;
        let current = tx
            .query_row(
                "SELECT COALESCE(MAX(revision),0) FROM admin_config",
                [],
                |row| row.get::<_, i64>(0),
            )
            .map_err(StoreError::Admin)?;
        if current != expected {
            return Err(StoreError::AdminConflict);
        }
        let next = current.checked_add(1).ok_or(StoreError::AdminConflict)?;
        tx.execute(
            "INSERT INTO admin_config(revision,document,saved_at_ms,actor) VALUES (?1,?2,?3,?4)",
            params![
                next,
                document,
                system_time_to_unix_ms(SystemTime::now())?,
                audit.actor
            ],
        )
        .map_err(StoreError::Admin)?;
        tx.execute("DELETE FROM admin_config WHERE revision<=?1", [next - 50])
            .map_err(StoreError::Admin)?;
        audit.write(&tx)?;
        tx.commit().map_err(StoreError::Admin)?;
        Ok(next)
    }

    pub(super) fn redrive(
        &mut self,
        sources: &[i64],
        remove_source: bool,
        actor: &str,
        allowed_namespaces: Option<&str>,
    ) -> Result<(Vec<RedriveOutcome>, bool), StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::Admin)?;
        let mut outcomes = Vec::with_capacity(sources.len());
        let mut created = Vec::new();
        for &source in sources {
            if let Some(allowed) = allowed_namespaces {
                let authorized: bool = tx
                    .query_row(
                        "SELECT EXISTS(SELECT 1 FROM deliveries WHERE id=?1
                         AND namespace IN (SELECT value FROM json_each(?2)))",
                        params![source, allowed],
                        |row| row.get(0),
                    )
                    .map_err(StoreError::Admin)?;
                if !authorized {
                    outcomes.push(RedriveOutcome::Missing(source));
                    continue;
                }
            }
            let (outcome, receipt) = redrive_on(&tx, source, remove_source, actor)?;
            outcomes.push(outcome);
            created.extend(receipt);
        }
        tx.commit().map_err(StoreError::Admin)?;
        let notify = !created.is_empty();
        for receipt in created {
            self.record_publish(&PublishOutcome::Created(receipt));
        }
        Ok((outcomes, notify))
    }
}

pub(in crate::broker) struct Redriven {
    pub source: i64,
    pub message: i64,
    pub delivery: i64,
    pub existing: bool,
    pub removed: bool,
    pub removed_now: bool,
}

pub(in crate::broker) enum RedriveOutcome {
    Redriven(Redriven),
    Missing(i64),
    NotDeadLettered(i64),
}

fn redrive_on(
    tx: &Transaction<'_>,
    source: i64,
    remove_source: bool,
    actor: &str,
) -> Result<(RedriveOutcome, Option<PublishReceipt>), StoreError> {
    let existing = tx
        .query_row(
            "SELECT message_id, delivery_id, removed_at_ms FROM admin_redrives WHERE source_delivery=?1",
            [source],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?, row.get::<_, Option<i64>>(2)?)),
        )
        .optional()
        .map_err(StoreError::Admin)?;

    let (message, delivery, removed, receipt) = if let Some((message, delivery, removed_at)) =
        existing
    {
        (message, delivery, removed_at.is_some(), None)
    } else {
        let original = tx.query_row(
            "SELECT namespace,message_id,target_kind,target_name,subscription_name,state FROM deliveries WHERE id=?1",
            [source], |row| Ok((row.get::<_,String>(0)?,row.get::<_,i64>(1)?,row.get::<_,String>(2)?,
                row.get::<_,String>(3)?,row.get::<_,Option<String>>(4)?,row.get::<_,String>(5)?)),
        ).optional().map_err(StoreError::Admin)?;
        let Some((ns, original_id, kind, name, subscription, state)) = original else {
            return Ok((RedriveOutcome::Missing(source), None));
        };
        if state != "dead_lettered" {
            return Ok((RedriveOutcome::NotDeadLettered(source), None));
        }
        let namespace: EntityName = ns.parse().map_err(StoreError::Message)?;
        let stored = get_message_on(
            tx,
            &namespace,
            message_id_from_sql(original_id).map_err(StoreError::Message)?,
        )?
        .ok_or(StoreError::Admin(rusqlite::Error::QueryReturnedNoRows))?;
        let original = stored.message();
        let target_name: EntityName = name.parse().map_err(StoreError::Message)?;
        let delivery_target = match (kind.as_str(), subscription) {
            ("queue", None) => DeliveryTarget::Queue(target_name),
            ("topic", Some(subscription)) => DeliveryTarget::Subscription {
                topic: target_name,
                subscription: subscription.parse().map_err(StoreError::Message)?,
            },
            _ => return Err(StoreError::AdminConflict),
        };
        let headers = MessageHeaders::try_from_entries(
            original
                .metadata()
                .headers()
                .values()
                .iter()
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect(),
        )
        .map_err(StoreError::Message)?;
        let metadata =
            MessageMetadata::try_new(headers, original.metadata().correlation_id().clone(), None)
                .map_err(StoreError::Message)?;
        let mut message = NewMessage::try_new(
            original.target().clone(),
            original.subject().clone(),
            original.content_type().clone(),
            original.payload().clone(),
            metadata,
        )
        .map_err(StoreError::Message)?;
        if let Some(key) = original.ordering_key() {
            message = message
                .with_ordering_key(key.to_owned())
                .map_err(StoreError::Message)?;
        }
        if let Some(ttl) = original.ttl() {
            message = message.with_ttl(ttl);
        }
        let inserted = insert_message_on(tx, &namespace, &message)?;
        insert_deliveries(tx, &namespace, &inserted, &[delivery_target])?;
        let (message_id, delivery_id) = (message_id_to_sql(inserted.id)?, tx.last_insert_rowid());
        tx.execute(
            "INSERT INTO admin_redrives(source_delivery,message_id,delivery_id) VALUES (?1,?2,?3)",
            params![source, message_id, delivery_id],
        )
        .map_err(StoreError::Admin)?;
        (
            message_id,
            delivery_id,
            false,
            Some(PublishReceipt::new(inserted.id, inserted.accepted_at, 1)),
        )
    };

    let removing = remove_source && !removed;
    if removing {
        tx.execute(
            "UPDATE admin_redrives SET removed_at_ms=?2 WHERE source_delivery=?1",
            params![source, system_time_to_unix_ms(SystemTime::now())?],
        )
        .map_err(StoreError::Admin)?;
    }
    if removing || receipt.is_some() {
        Audit {
            actor: actor.to_owned(),
            action: if removing {
                "delivery.redrive_remove"
            } else {
                "delivery.redrive"
            },
            target: source.to_string(),
        }
        .write(tx)?;
    }
    Ok((
        RedriveOutcome::Redriven(Redriven {
            source,
            message,
            delivery,
            existing: receipt.is_none(),
            removed: removed || removing,
            removed_now: removing,
        }),
        receipt,
    ))
}

fn exists(tx: &Connection, sql: &str, bind: impl rusqlite::Params) -> Result<bool, StoreError> {
    tx.query_row(sql, bind, |row| row.get(0))
        .map_err(StoreError::Admin)
}

fn delete_resource(tx: &Transaction<'_>, resource: &Resource) -> Result<usize, StoreError> {
    let ns = resource.namespace.as_str();
    let name = resource.name.as_str();
    let topic = resource
        .topic
        .as_ref()
        .map(EntityName::as_str)
        .unwrap_or("");
    match resource.kind {
        ResourceKind::Namespace => {
            if exists(tx, "SELECT EXISTS(SELECT 1 FROM queues WHERE namespace=?1 UNION ALL SELECT 1 FROM topics WHERE namespace=?1 UNION ALL SELECT 1 FROM messages WHERE namespace=?1 UNION ALL SELECT 1 FROM api_keys WHERE namespace=?1)", [ns])? {
                return Err(StoreError::AdminConflict);
            }
            tx.execute("DELETE FROM namespaces WHERE name=?1", [ns])
        }
        ResourceKind::Queue | ResourceKind::Topic => {
            if exists(tx, "SELECT EXISTS(SELECT 1 FROM messages WHERE namespace=?1 AND target_kind=?2 AND target_name=?3)", params![ns,resource.kind.label(),name])?
                || resource.kind == ResourceKind::Topic && exists(tx, "SELECT EXISTS(SELECT 1 FROM subscriptions WHERE namespace=?1 AND topic_name=?2)", params![ns,name])? {
                return Err(StoreError::AdminConflict);
            }
            let sql = if resource.kind == ResourceKind::Queue { "DELETE FROM queues WHERE namespace=?1 AND name=?2" }
                else { "DELETE FROM topics WHERE namespace=?1 AND name=?2" };
            tx.execute(sql,params![ns,name])
        }
        ResourceKind::Subscription => {
            if exists(tx, "SELECT EXISTS(SELECT 1 FROM deliveries WHERE namespace=?1 AND target_kind='topic' AND target_name=?2 AND subscription_name=?3)", params![ns,topic,name])? {
                return Err(StoreError::AdminConflict);
            }
            tx.execute("DELETE FROM subscription_filters WHERE namespace=?1 AND topic_name=?2 AND subscription_name=?3",params![ns,topic,name]).map_err(StoreError::Admin)?;
            tx.execute("DELETE FROM subscriptions WHERE namespace=?1 AND topic_name=?2 AND name=?3",params![ns,topic,name])
        }
    }.map_err(StoreError::Admin)
}

impl MessageStoreHandle {
    pub(in crate::broker) async fn audit(&self, audit: Audit) -> Result<(), StoreError> {
        self.execute_on_worker("audit", move |store| store.audit(&audit))
            .await
    }

    pub(in crate::broker) async fn write_resource(
        &self,
        resource: Resource,
        filters: Vec<String>,
        replace: bool,
        audit: Audit,
    ) -> Result<(), StoreError> {
        self.execute_on_worker("write_resource", move |store| {
            store.resource(resource, filters, replace, false, &audit)
        })
        .await
    }

    pub(in crate::broker) async fn delete_resource(
        &self,
        resource: Resource,
        audit: Audit,
        policy: Option<
            tokio::sync::watch::Receiver<std::sync::Arc<crate::broker::access::Snapshot>>,
        >,
    ) -> Result<(), StoreError> {
        self.execute_on_worker("delete_resource", move |store| {
            if policy.is_some_and(|active| active.borrow().references_resource(&resource)) {
                return Err(StoreError::AdminConflict);
            }
            store.resource(resource, Vec::new(), false, true, &audit)
        })
        .await
    }

    pub(in crate::broker) async fn set_role(
        &self,
        target: (String, String),
        role: Option<&'static str>,
        audit: Audit,
    ) -> Result<(), StoreError> {
        self.execute_on_worker("set_role", move |store| {
            store.set_role(&target.0, &target.1, role, &audit)
        })
        .await
    }

    pub(in crate::broker) async fn save_config(
        &self,
        expected: i64,
        document: String,
        audit: Audit,
    ) -> Result<i64, StoreError> {
        self.execute_on_worker("save_config", move |store| {
            store.save_config(expected, &document, &audit)
        })
        .await
    }

    pub(in crate::broker) async fn redrive(
        &self,
        sources: Vec<i64>,
        remove_source: bool,
        actor: String,
        allowed: NamespaceAccess,
    ) -> Result<Vec<RedriveOutcome>, StoreError> {
        let allowed = allowed.into_sql_filter();
        self.execute_with_availability("redrive", move |store| {
            store
                .redrive(&sources, remove_source, &actor, allowed.as_deref())
                .map(|(outcomes, created)| (outcomes, Availability::changed(created)))
        })
        .await
    }

    pub(in crate::broker) async fn prune_audited(
        &self,
        namespace: EntityName,
        options: super::retention::PruneOptions,
        audit: Audit,
    ) -> Result<super::retention::PruneResult, StoreError> {
        self.execute_on_worker("prune", move |store| {
            store.prune_audited(&namespace, options, Some(&audit))
        })
        .await
    }
}
