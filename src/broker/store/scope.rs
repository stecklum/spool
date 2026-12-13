//! SQLite operations for validated scopes. Values are always bound parameters.
use crate::broker::scope::{NamespaceAccess, Scope};
use rusqlite::{Connection, OptionalExtension};

impl NamespaceAccess {
    // Bind one JSON array to json_each. An empty array grants no access.
    pub(super) fn into_sql_filter(self) -> Option<String> {
        match self {
            Self::All => None,
            Self::Only(names) => Some(serde_json::to_string(&names).expect("strings serialize")),
        }
    }
}

impl Scope {
    pub(super) fn delivery_state(
        &self,
        db: &Connection,
    ) -> rusqlite::Result<Option<crate::broker::store::delivery_pause::DeliveryState>> {
        use crate::broker::store::delivery_pause::read_delivery_state;
        match (
            self.kind.as_deref(),
            self.namespace.as_deref(),
            self.name.as_deref(),
            self.subscription.as_deref(),
        ) {
            (Some("queue"), Some(namespace), Some(name), None) => {
                read_delivery_state(db, namespace, "queue", name, None).map(Some)
            }
            (Some("subscription"), Some(namespace), Some(topic), Some(name)) => {
                read_delivery_state(db, namespace, "topic", topic, Some(name)).map(Some)
            }
            _ => Ok(None),
        }
    }

    pub(super) fn exists(&self, db: &Connection) -> rusqlite::Result<bool> {
        let sql = match self.kind.as_deref() {
            Some("queue") => "SELECT 1 FROM queues WHERE namespace=?1 AND name=?2",
            Some("topic") => "SELECT 1 FROM topics WHERE namespace=?1 AND name=?2",
            Some("subscription") => {
                "SELECT 1 FROM subscriptions WHERE namespace=?1 AND topic_name=?2 AND name=?3"
            }
            _ if self.namespace.is_some() => "SELECT 1 FROM namespaces WHERE name=?1",
            _ => return Ok(true),
        };
        let values = self
            .namespace
            .iter()
            .chain(&self.name)
            .chain(&self.subscription);
        db.query_row(sql, rusqlite::params_from_iter(values), |_| Ok(()))
            .optional()
            .map(|found| found.is_some())
    }

    pub(super) fn conditions(
        &self,
        alias: &str,
        values: &mut Vec<rusqlite::types::Value>,
    ) -> String {
        let mut sql = String::new();
        if let Some(namespace) = &self.namespace {
            sql.push_str(&format!(
                " AND {alias}.namespace=?{}",
                push(values, namespace.clone())
            ));
        }
        if let Some(kind) = &self.kind {
            let kind = if kind == "subscription" {
                "topic"
            } else {
                kind.as_str()
            };
            sql.push_str(&format!(
                " AND {alias}.target_kind=?{}",
                push(values, kind.to_owned())
            ));
        }
        if let Some(name) = &self.name {
            sql.push_str(&format!(
                " AND {alias}.target_name=?{}",
                push(values, name.clone())
            ));
        }
        if let Some(subscription) = &self.subscription {
            sql.push_str(&format!(
                " AND {alias}.subscription_name=?{}",
                push(values, subscription.clone())
            ));
        }
        sql
    }
}

pub(super) fn push<T: Into<rusqlite::types::Value>>(
    values: &mut Vec<rusqlite::types::Value>,
    value: T,
) -> usize {
    values.push(value.into());
    values.len()
}
