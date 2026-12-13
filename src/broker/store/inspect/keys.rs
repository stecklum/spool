use std::collections::HashSet;

use rusqlite::{Connection, params};
use serde::Serialize;

use crate::broker::security::authorization::AuthorizationPolicy;

use super::now_ms;

const PAGE_SIZE: usize = 100;
const LIST_API_KEYS: &str = include_str!("../scripts/list_api_keys.sql");

#[derive(Clone, Copy)]
pub(in crate::broker) enum KeyMode {
    AnyLifetime,
    ExpiringOnly,
    Disabled,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(in crate::broker) struct KeyPage {
    items: Vec<KeyItem>,
    next_after: Option<String>,
    sampled_at_ms: i64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct KeyItem {
    key_id: String,
    application: String,
    created_at_ms: i64,
    revoked_at_ms: Option<i64>,
    expires_at_ms: Option<i64>,
    status: KeyStatus,
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum KeyStatus {
    Revoked,
    Expired,
    Disabled,
    NoPolicy,
    Valid,
}

impl super::Reader {
    pub(in crate::broker) async fn keys(
        &self,
        namespace: String,
        after: Option<String>,
        policy: std::sync::Arc<AuthorizationPolicy>,
        mode: KeyMode,
    ) -> Result<KeyPage, super::ReadError> {
        self.read(move |db| read(db, &namespace, after.as_deref(), &policy, mode))
            .await
    }
}

fn read(
    db: &Connection,
    namespace: &str,
    after: Option<&str>,
    policy: &AuthorizationPolicy,
    mode: KeyMode,
) -> rusqlite::Result<KeyPage> {
    let applications = policy
        .identities()
        .filter(|identity| identity.namespace().as_str() == namespace)
        .map(|identity| identity.application().as_str())
        .collect::<HashSet<_>>();
    let mut statement = db.prepare(LIST_API_KEYS)?;
    let sampled_at_ms = now_ms();
    let mut items = statement
        .query_map(
            params![namespace, after.unwrap_or_default(), PAGE_SIZE as i64 + 1],
            |row| {
                let application: String = row.get("application")?;
                let revoked_at_ms: Option<i64> = row.get("revoked_at_unix_ms")?;
                let expires_at_ms: Option<i64> = row.get("expires_at_unix_ms")?;
                let status = if revoked_at_ms.is_some() {
                    KeyStatus::Revoked
                } else if expires_at_ms.is_some_and(|expires| expires <= sampled_at_ms) {
                    KeyStatus::Expired
                } else if matches!(mode, KeyMode::Disabled)
                    || (matches!(mode, KeyMode::ExpiringOnly) && expires_at_ms.is_none())
                {
                    KeyStatus::Disabled
                } else if !applications.contains(application.as_str()) {
                    KeyStatus::NoPolicy
                } else {
                    KeyStatus::Valid
                };
                Ok(KeyItem {
                    key_id: row.get("id")?,
                    application,
                    created_at_ms: row.get("created_at_unix_ms")?,
                    revoked_at_ms,
                    expires_at_ms,
                    status,
                })
            },
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;

    let next_after = if items.len() > PAGE_SIZE {
        items.truncate(PAGE_SIZE);
        items.last().map(|item| item.key_id.clone())
    } else {
        None
    };
    Ok(KeyPage {
        items,
        next_after,
        sampled_at_ms,
    })
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use crate::broker::store::SqliteMessageStore;

    use super::*;

    #[test]
    fn administration_key_listing_preserves_scope_status_and_cursor() {
        let directory = tempfile::tempdir().unwrap();
        let db_path = directory.path().join("broker.db");
        let mut store = SqliteMessageStore::open(&db_path).unwrap();
        for namespace in ["demo", "private"] {
            store.create_namespace(&namespace.parse().unwrap()).unwrap();
        }
        let mut db = Connection::open(&db_path).unwrap();
        let tx = db.transaction().unwrap();
        let key_id = |index| format!("AAAAAAAAAAAAAAAAAA{index:03}A");
        {
            let mut insert = tx
                .prepare(
                    "INSERT INTO api_keys (id, namespace, application, secret_digest,
                                           created_at_unix_ms, revoked_at_unix_ms, expires_at_unix_ms)
                     VALUES (?1, ?2, ?3, zeroblob(32), 1, ?4, ?5)",
                )
                .unwrap();
            for index in 0..=PAGE_SIZE {
                let (application, revoked, expires) = match index {
                    0 => ("unbound", Some(3), Some(2)),
                    1 => ("unbound", None, Some(2)),
                    2 => ("worker", None, None),
                    3 => ("unbound", None, Some(i64::MAX)),
                    _ => ("worker", None, Some(i64::MAX)),
                };
                insert
                    .execute(params![
                        key_id(index),
                        "demo",
                        application,
                        revoked,
                        expires
                    ])
                    .unwrap();
            }
            insert
                .execute(params![
                    key_id(PAGE_SIZE + 1),
                    "private",
                    "unbound",
                    3,
                    i64::MAX
                ])
                .unwrap();
        }
        tx.commit().unwrap();
        let policy = AuthorizationPolicy::parse(
            br#"
                [[applications]]
                namespace = "demo"
                application = "worker"

                [[applications]]
                namespace = "private"
                application = "unbound"
            "#,
        )
        .unwrap();

        let list = |after, mode| {
            serde_json::to_value(read(&db, "demo", after, &policy, mode).unwrap()).unwrap()
        };
        let page = list(None, KeyMode::ExpiringOnly);
        let items = page["items"].as_array().unwrap();
        assert_eq!(items.len(), PAGE_SIZE);
        assert!(page["sampledAtMs"].is_i64());
        assert_eq!(
            items[0],
            json!({
                "keyId": key_id(0), "application": "unbound", "createdAtMs": 1,
                "revokedAtMs": 3, "expiresAtMs": 2, "status": "revoked",
            })
        );
        assert_eq!(items[1]["status"], "expired");
        assert_eq!(items[2]["status"], "disabled");
        assert_eq!(items[3]["status"], "no_policy");
        assert_eq!(items[4]["status"], "valid");
        assert_eq!(page["nextAfter"], key_id(PAGE_SIZE - 1));
        let cursor = page["nextAfter"].as_str().unwrap();

        let page_two = list(Some(cursor), KeyMode::ExpiringOnly);
        assert_eq!(page_two["items"].as_array().unwrap().len(), 1);
        assert_eq!(page_two["items"][0]["keyId"], key_id(PAGE_SIZE));
        assert_eq!(page_two["nextAfter"], Value::Null);
        assert_eq!(
            list(Some(cursor), KeyMode::Disabled)["items"][0]["status"],
            "disabled"
        );
        assert_eq!(
            list(None, KeyMode::AnyLifetime)["items"][2]["status"],
            "valid"
        );
    }
}
