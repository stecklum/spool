//! Bounded, read-only operator queries. Names and JSON documents remain opaque to storage.
use super::{ReadError, Reader};
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use std::path::Path;

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(in crate::broker) struct ConfigHistory {
    items: Vec<RevisionSummary>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct RevisionSummary {
    revision: i64,
    saved_at_ms: i64,
    actor: String,
}

#[derive(Deserialize)]
pub(in crate::broker) struct AuditQuery {
    before: Option<i64>,
    pub(in crate::broker) actor: Option<String>,
    pub(in crate::broker) action: Option<String>,
    pub(in crate::broker) target: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(in crate::broker) struct AuditPage {
    items: Vec<AuditEntry>,
    next_before: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct AuditEntry {
    id: String,
    time_ms: i64,
    actor: String,
    action: String,
    target: String,
}

impl Reader {
    pub(in crate::broker) async fn roles(
        &self,
    ) -> Result<Vec<(String, String, String)>, ReadError> {
        self.read(|db| {
            let mut query = db.prepare("SELECT issuer,subject,role FROM admin_roles")?;
            query
                .query_map([], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                    ))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()
        })
        .await
    }

    pub(in crate::broker) async fn config_history(&self) -> Result<ConfigHistory, ReadError> {
        self.read(|db| {
            let mut statement = db.prepare(
                "SELECT revision,saved_at_ms,actor FROM admin_config ORDER BY revision DESC LIMIT 50",
            )?;
            let items = statement.query_map([], |row| Ok(RevisionSummary {
                revision: row.get(0)?, saved_at_ms: row.get(1)?, actor: row.get(2)?,
            }))?.collect::<rusqlite::Result<_>>()?;
            Ok(ConfigHistory {items})
        }).await
    }

    pub(in crate::broker) async fn config_document(
        &self,
        revision: i64,
    ) -> Result<Option<String>, ReadError> {
        self.read(move |db| {
            db.query_row(
                "SELECT document FROM admin_config WHERE revision=?1",
                [revision],
                |row| row.get(0),
            )
            .optional()
        })
        .await
    }

    pub(in crate::broker) async fn audit_log(
        &self,
        query: AuditQuery,
    ) -> Result<AuditPage, ReadError> {
        self.read(move |db| {
            let mut statement = db.prepare(
                "SELECT id,time_ms,actor,action,target FROM admin_audit
                WHERE id<?1 AND (?2 IS NULL OR instr(lower(actor),lower(?2))>0)
                AND (?3 IS NULL OR instr(lower(action),lower(?3))>0)
                AND (?4 IS NULL OR instr(lower(target),lower(?4))>0) ORDER BY id DESC LIMIT 101",
            )?;
            let mut items = statement
                .query_map(
                    params![
                        query.before.unwrap_or(i64::MAX),
                        query.actor,
                        query.action,
                        query.target
                    ],
                    |row| {
                        Ok(AuditEntry {
                            id: row.get::<_, i64>(0)?.to_string(),
                            time_ms: row.get(1)?,
                            actor: row.get(2)?,
                            action: row.get(3)?,
                            target: row.get(4)?,
                        })
                    },
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let next_before = if items.len() > 100 {
                items.pop();
                items.last().map(|item| item.id.clone())
            } else {
                None
            };
            Ok(AuditPage { items, next_before })
        })
        .await
    }
}

pub(in crate::broker) fn latest_document(path: &Path) -> rusqlite::Result<Option<(i64, String)>> {
    if !path.is_file() {
        return Ok(None);
    }
    let db = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    db.busy_timeout(std::time::Duration::from_secs(1))?;
    let exists = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='admin_config')",
        [],
        |row| row.get::<_, bool>(0),
    )?;
    if !exists {
        return Ok(None);
    }
    let revision = db
        .query_row(
            "SELECT revision,document FROM admin_config ORDER BY revision DESC LIMIT 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    Ok(revision)
}
