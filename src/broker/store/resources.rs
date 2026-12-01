use std::collections::BTreeMap;

use rusqlite::{Connection, TransactionBehavior, params};

use crate::broker::{
    delivery::DeliveryTarget,
    message::{EntityName, PublishTarget},
    resource::{EntityKey, Page, ResourceError, SubscriptionDefinition, SubscriptionKey},
};

use super::{
    SqliteMessageStore, StoreError,
    namespaces::{page_fetch_limit, query_name_page, require_namespace},
};

const INSERT_QUEUE: &str = include_str!("scripts/insert_queue.sql");
const INSERT_TOPIC: &str = include_str!("scripts/insert_topic.sql");
const QUEUE_EXISTS: &str = include_str!("scripts/queue_exists.sql");
const TOPIC_EXISTS: &str = include_str!("scripts/topic_exists.sql");
const SUBSCRIPTION_EXISTS: &str = include_str!("scripts/subscription_exists.sql");
const INSERT_SUBSCRIPTION: &str = include_str!("scripts/insert_subscription.sql");
const INSERT_FILTER: &str = include_str!("scripts/insert_subscription_filter.sql");
const LIST_SUBSCRIPTIONS: &str = include_str!("scripts/list_subscriptions.sql");
const LIST_QUEUES: &str = include_str!("scripts/list_queues.sql");
const LIST_TOPICS: &str = include_str!("scripts/list_topics.sql");

impl SqliteMessageStore {
    pub(crate) fn list_queues(
        &mut self,
        namespace: &EntityName,
        after: Option<&EntityName>,
        limit: usize,
    ) -> Result<Page<EntityName>, StoreError> {
        self.list_entities(LIST_QUEUES, namespace, after, limit)
    }

    pub(crate) fn list_topics(
        &mut self,
        namespace: &EntityName,
        after: Option<&EntityName>,
        limit: usize,
    ) -> Result<Page<EntityName>, StoreError> {
        self.list_entities(LIST_TOPICS, namespace, after, limit)
    }

    fn list_entities(
        &mut self,
        sql: &str,
        namespace: &EntityName,
        after: Option<&EntityName>,
        limit: usize,
    ) -> Result<Page<EntityName>, StoreError> {
        let fetch_limit = page_fetch_limit(limit)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .map_err(StoreError::ReadResource)?;
        require_namespace(&tx, namespace)?;
        let page = query_name_page(
            &tx,
            sql,
            params![
                namespace.as_str(),
                after.map_or("", EntityName::as_str),
                fetch_limit
            ],
            limit,
            StoreError::ReadResource,
        )?;
        tx.commit().map_err(StoreError::ReadResource)?;
        Ok(page)
    }

    pub(crate) fn create_entity(&mut self, key: &EntityKey) -> Result<(), StoreError> {
        let sql = match key.target() {
            PublishTarget::Queue(_) => INSERT_QUEUE,
            PublishTarget::Topic(_) => INSERT_TOPIC,
        };
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::WriteResource)?;
        require_namespace(&tx, key.namespace())?;

        let inserted = tx
            .execute(
                sql,
                params![key.namespace().as_str(), key.target().entity_name()],
            )
            .map_err(StoreError::WriteResource)?;

        if inserted == 0 {
            return Err(StoreError::ResourceAlreadyExists);
        }

        tx.commit().map_err(StoreError::WriteResource)
    }

    #[cfg(test)]
    pub(crate) fn entity_exists(&self, key: &EntityKey) -> Result<bool, StoreError> {
        entity_exists_on(&self.connection, key)
    }

    pub(super) fn require_delivery_target(
        &self,
        namespace: &EntityName,
        target: &DeliveryTarget,
    ) -> Result<(), StoreError> {
        require_delivery_target(&self.connection, namespace, target)
    }

    pub(crate) fn create_subscription(
        &mut self,
        definition: &SubscriptionDefinition,
    ) -> Result<(), StoreError> {
        let key = definition.key();
        let namespace = key.namespace().as_str();
        let topic = key.topic().as_str();
        let subscription = key.subscription().as_str();

        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::WriteResource)?;

        require_namespace(&tx, key.namespace())?;
        require_topic(&tx, key.namespace(), key.topic())?;

        let inserted = tx
            .execute(INSERT_SUBSCRIPTION, params![namespace, topic, subscription])
            .map_err(StoreError::WriteResource)?;

        if inserted == 0 {
            return Err(StoreError::ResourceAlreadyExists);
        }

        {
            let mut insert_filter = tx
                .prepare(INSERT_FILTER)
                .map_err(StoreError::WriteResource)?;

            for (position, pattern) in definition.patterns().iter().enumerate() {
                let position = i64::try_from(position)
                    .map_err(|_| StoreError::Resource(ResourceError::TooManyFilters))?;

                insert_filter
                    .execute(params![
                        namespace,
                        topic,
                        subscription,
                        position,
                        pattern.to_string()
                    ])
                    .map_err(StoreError::WriteResource)?;
            }
        }

        tx.commit().map_err(StoreError::WriteResource)
    }

    pub(crate) fn list_subscriptions(
        &mut self,
        namespace: &EntityName,
        topic: &EntityName,
    ) -> Result<Vec<SubscriptionDefinition>, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .map_err(StoreError::ReadResource)?;

        require_namespace(&tx, namespace)?;
        let subscriptions = load_subscriptions(&tx, namespace, topic)?;
        tx.commit().map_err(StoreError::ReadResource)?;

        Ok(subscriptions)
    }
}

pub(super) fn require_delivery_target(
    connection: &Connection,
    namespace: &EntityName,
    target: &DeliveryTarget,
) -> Result<(), StoreError> {
    require_namespace(connection, namespace)?;
    let exists = match target {
        DeliveryTarget::Queue(queue) => {
            resource_exists_on(connection, QUEUE_EXISTS, namespace, queue.as_str())?
        }
        DeliveryTarget::Subscription {
            topic,
            subscription,
        } => connection
            .query_row(
                SUBSCRIPTION_EXISTS,
                params![namespace.as_str(), topic.as_str(), subscription.as_str()],
                |row| row.get(0),
            )
            .map_err(StoreError::ReadResource)?,
    };
    if exists {
        Ok(())
    } else {
        Err(StoreError::TargetNotFound)
    }
}

pub(super) fn entity_exists_on(
    connection: &Connection,
    key: &EntityKey,
) -> Result<bool, StoreError> {
    let sql = match key.target() {
        PublishTarget::Queue(_) => QUEUE_EXISTS,
        PublishTarget::Topic(_) => TOPIC_EXISTS,
    };
    resource_exists_on(connection, sql, key.namespace(), key.target().entity_name())
}

fn resource_exists_on(
    connection: &Connection,
    sql: &str,
    namespace: &EntityName,
    name: &str,
) -> Result<bool, StoreError> {
    connection
        .query_row(sql, params![namespace.as_str(), name], |row| row.get(0))
        .map_err(StoreError::ReadResource)
}

pub(super) fn require_topic(
    connection: &Connection,
    namespace: &EntityName,
    topic: &EntityName,
) -> Result<(), StoreError> {
    if resource_exists_on(connection, TOPIC_EXISTS, namespace, topic.as_str())? {
        Ok(())
    } else {
        Err(StoreError::TopicNotFound)
    }
}

struct RawSubscriptionFilterRow {
    subscription_name: String,
    position: Option<i64>,
    pattern: Option<String>,
}

pub(super) fn load_subscriptions(
    connection: &Connection,
    namespace: &EntityName,
    topic: &EntityName,
) -> Result<Vec<SubscriptionDefinition>, StoreError> {
    require_topic(connection, namespace, topic)?;

    let mut statement = connection
        .prepare(LIST_SUBSCRIPTIONS)
        .map_err(StoreError::ReadResource)?;

    let rows = statement
        .query_map(params![namespace.as_str(), topic.as_str()], |row| {
            Ok(RawSubscriptionFilterRow {
                subscription_name: row.get(0)?,
                position: row.get(1)?,
                pattern: row.get(2)?,
            })
        })
        .map_err(StoreError::ReadResource)?;

    let mut grouped: BTreeMap<String, Vec<String>> = BTreeMap::new();

    for row in rows {
        let row = row.map_err(StoreError::ReadResource)?;
        let patterns = grouped.entry(row.subscription_name).or_default();

        match (row.position, row.pattern) {
            (Some(position), Some(pattern)) if usize::try_from(position) == Ok(patterns.len()) => {
                patterns.push(pattern);
            }
            (None, None) => {}
            _ => {
                return Err(StoreError::invalid_stored_data(
                    "subscription_filters.position",
                    None,
                ));
            }
        }
    }

    grouped
        .into_iter()
        .map(|(name, patterns)| {
            let subscription = name.parse().map_err(|error| {
                StoreError::invalid_stored_data("subscriptions.name", Some(error))
            })?;
            let key = SubscriptionKey::new(namespace.clone(), topic.clone(), subscription);
            SubscriptionDefinition::try_new(key, patterns)
                .map_err(|_| StoreError::invalid_stored_data("subscription_filters", None))
        })
        .collect()
}
