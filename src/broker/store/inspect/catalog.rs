use rusqlite::{Connection, ErrorCode, params};
use serde::Serialize;

use crate::broker::store::{
    administration::ResourceKind,
    delivery_pause::{DeliveryState, read_delivery_state},
    projection::{self, CatalogCounts},
};

use super::{NamespaceAccess, Scope, now_ms};

#[derive(serde::Deserialize)]
pub(in crate::broker) struct CatalogQuery {
    pub(in crate::broker) kind: ResourceKind,
    pub(in crate::broker) namespace: Option<String>,
    pub(in crate::broker) topic: Option<String>,
    pub(in crate::broker) after: Option<String>,
    #[serde(default)]
    pub(in crate::broker) counts: bool,
}

const PAGE_SIZE: usize = 100;

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(in crate::broker) struct CatalogPage {
    items: Vec<CatalogItem>,
    next_after: Option<String>,
    sampled_at_ms: Option<i64>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct CatalogItem {
    kind: &'static str,
    namespace: String,
    name: String,
    topic: Option<String>,
    filters: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    counts: Option<CatalogCounts>,
    #[serde(skip_serializing_if = "Option::is_none")]
    delivery_state: Option<DeliveryState>,
    #[serde(skip)]
    cursor: String,
}

impl super::Reader {
    pub(in crate::broker) async fn catalog(
        &self,
        query: CatalogQuery,
        allowed: NamespaceAccess,
    ) -> Result<CatalogPage, super::ReadError> {
        self.read(move |db| read(db, query, allowed.into_sql_filter()))
            .await
    }
}

fn read(
    db: &mut Connection,
    query: CatalogQuery,
    allowed_namespaces: Option<String>,
) -> rusqlite::Result<CatalogPage> {
    let tx = db.transaction()?;
    let sql = match query.kind {
        ResourceKind::Namespace => {
            "SELECT name,name,NULL,name FROM namespaces
             WHERE name>?3 AND ?1 IS NULL AND ?2 IS NULL
             AND (?4 IS NULL OR name IN (SELECT value FROM json_each(?4))) ORDER BY name LIMIT ?5"
        }
        ResourceKind::Queue => {
            "SELECT namespace,name,NULL,namespace||'/'||name FROM queues
             WHERE (?1 IS NULL OR namespace=?1) AND ?2 IS NULL AND namespace||'/'||name>?3
             AND (?4 IS NULL OR namespace IN (SELECT value FROM json_each(?4))) ORDER BY namespace||'/'||name LIMIT ?5"
        }
        ResourceKind::Topic => {
            "SELECT namespace,name,NULL,namespace||'/'||name FROM topics
             WHERE (?1 IS NULL OR namespace=?1) AND ?2 IS NULL AND namespace||'/'||name>?3
             AND (?4 IS NULL OR namespace IN (SELECT value FROM json_each(?4))) ORDER BY namespace||'/'||name LIMIT ?5"
        }
        ResourceKind::Subscription => {
            "SELECT namespace,name,topic_name,namespace||'/'||topic_name||'/'||name FROM subscriptions
             WHERE (?1 IS NULL OR namespace=?1) AND (?2 IS NULL OR topic_name=?2)
             AND (?4 IS NULL OR namespace IN (SELECT value FROM json_each(?4)))
             AND namespace||'/'||topic_name||'/'||name>?3 ORDER BY namespace||'/'||topic_name||'/'||name LIMIT ?5"
        }
    };
    let mut items = tx
        .prepare(sql)?
        .query_map(
            params![
                query.namespace,
                query.topic,
                query.after.unwrap_or_default(),
                allowed_namespaces,
                PAGE_SIZE as i64 + 1,
            ],
            |row| {
                Ok(CatalogItem {
                    kind: query.kind.label(),
                    namespace: row.get(0)?,
                    name: row.get(1)?,
                    topic: row.get(2)?,
                    cursor: row.get(3)?,
                    filters: Vec::new(),
                    counts: None,
                    delivery_state: None,
                })
            },
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;

    let next_after = if items.len() > PAGE_SIZE {
        items.truncate(PAGE_SIZE);
        items.last().map(|item| item.cursor.clone())
    } else {
        None
    };

    if query.kind == ResourceKind::Subscription {
        let mut statement = tx.prepare(
            "SELECT pattern FROM subscription_filters WHERE namespace=?1 AND topic_name=?2
             AND subscription_name=?3 ORDER BY position",
        )?;
        for item in &mut items {
            item.filters = statement
                .query_map(params![item.namespace, item.topic, item.name], |row| {
                    row.get(0)
                })?
                .collect::<rusqlite::Result<_>>()?;
        }
    }

    for item in &mut items {
        item.delivery_state = match query.kind {
            ResourceKind::Queue => Some(read_delivery_state(
                &tx,
                &item.namespace,
                "queue",
                &item.name,
                None,
            )?),
            ResourceKind::Subscription => item
                .topic
                .as_deref()
                .map(|topic| {
                    read_delivery_state(&tx, &item.namespace, "topic", topic, Some(&item.name))
                })
                .transpose()?,
            _ => None,
        };
    }

    let mut sampled_at_ms = None;
    if query.counts {
        let counts = items
            .iter()
            .map(|item| count_deliveries(&tx, query.kind, item))
            .collect::<rusqlite::Result<Vec<_>>>();
        match counts {
            Ok(counts) => {
                for (item, counts) in items.iter_mut().zip(counts) {
                    item.counts = Some(counts);
                }
                sampled_at_ms = Some(now_ms());
            }
            // The inventory is still usable if the optional counts exceed the read budget.
            Err(error) if error.sqlite_error_code() == Some(ErrorCode::OperationInterrupted) => {}
            Err(error) => return Err(error),
        }
    }

    Ok(CatalogPage {
        items,
        next_after,
        sampled_at_ms,
    })
}

fn count_deliveries(
    db: &Connection,
    kind: ResourceKind,
    item: &CatalogItem,
) -> rusqlite::Result<CatalogCounts> {
    let mut scope = Scope {
        namespace: Some(item.namespace.clone()),
        ..Scope::default()
    };
    match kind {
        ResourceKind::Namespace => {}
        ResourceKind::Subscription => {
            scope.kind = Some("subscription".into());
            scope.name = item.topic.clone();
            scope.subscription = Some(item.name.clone());
        }
        kind => {
            scope.kind = Some(kind.label().into());
            scope.name = Some(item.name.clone());
        }
    }
    projection::catalog_counts(db, &scope)
}
