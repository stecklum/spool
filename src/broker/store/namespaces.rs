use rusqlite::{Connection, Params, TransactionBehavior, params};

use crate::broker::{message::EntityName, resource::Page};

use super::{SqliteMessageStore, StoreError};

#[cfg(test)]
mod tests;

const CREATE_NAMESPACE: &str = include_str!("scripts/create_namespace.sql");
const NAMESPACE_EXISTS: &str = include_str!("scripts/namespace_exists.sql");
const LIST_NAMESPACES: &str = include_str!("scripts/list_namespaces.sql");

impl SqliteMessageStore {
    pub(crate) fn create_namespace(&mut self, namespace: &EntityName) -> Result<(), StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::WriteNamespace)?;

        let inserted = tx
            .execute(CREATE_NAMESPACE, [namespace.as_str()])
            .map_err(StoreError::WriteNamespace)?;

        if inserted == 0 {
            return Err(StoreError::NamespaceAlreadyExists);
        }

        tx.commit().map_err(StoreError::WriteNamespace)
    }

    pub(crate) fn get_namespace(&self, namespace: &EntityName) -> Result<EntityName, StoreError> {
        require_namespace(&self.connection, namespace)?;
        Ok(namespace.clone())
    }

    pub(crate) fn list_namespaces(
        &self,
        after: Option<&EntityName>,
        limit: usize,
    ) -> Result<Page<EntityName>, StoreError> {
        let fetch_limit = page_fetch_limit(limit)?;
        query_name_page(
            &self.connection,
            LIST_NAMESPACES,
            params![after.map_or("", EntityName::as_str), fetch_limit],
            limit,
            StoreError::ReadNamespace,
        )
    }
}

pub(super) fn require_namespace(
    connection: &Connection,
    namespace: &EntityName,
) -> Result<(), StoreError> {
    let exists = connection
        .query_row(NAMESPACE_EXISTS, [namespace.as_str()], |row| row.get(0))
        .map_err(StoreError::ReadNamespace)?;
    if exists {
        Ok(())
    } else {
        Err(StoreError::NamespaceNotFound)
    }
}

pub(super) fn page_fetch_limit(limit: usize) -> Result<i64, StoreError> {
    if !(1..=100).contains(&limit) {
        return Err(StoreError::InvalidPageLimit);
    }
    Ok(limit as i64 + 1)
}

pub(super) fn query_name_page(
    connection: &Connection,
    sql: &str,
    bindings: impl Params,
    limit: usize,
    read_error: fn(rusqlite::Error) -> StoreError,
) -> Result<Page<EntityName>, StoreError> {
    let mut statement = connection.prepare(sql).map_err(read_error)?;
    let rows = statement
        .query_map(bindings, |row| row.get::<_, String>(0))
        .map_err(read_error)?;
    let mut items = Vec::new();
    for row in rows {
        let name = row
            .map_err(read_error)?
            .parse()
            .map_err(|error| StoreError::invalid_stored_data("resource name", Some(error)))?;
        items.push(name);
    }
    let next_after = if items.len() > limit {
        items.truncate(limit);
        items.last().cloned()
    } else {
        None
    };
    Ok(Page::new(items, next_after))
}
