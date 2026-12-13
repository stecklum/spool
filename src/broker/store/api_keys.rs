use std::{
    sync::Arc,
    time::{Duration, SystemTime},
};
use tokio::sync::watch;

use rusqlite::{OptionalExtension, Row, TransactionBehavior, params};

use crate::broker::{
    access::Snapshot,
    message::EntityName,
    resource::Page,
    security::{ApiKey, ApiKeyId, ApiKeyIdentity, ApiKeyInfo, IssuedApiKey, SecretDigest},
};

use super::{
    SqliteMessageStore, StoreError,
    administration::Audit,
    namespaces::{page_fetch_limit, require_namespace},
    system_time_to_unix_ms, unix_ms_to_system_time,
};

#[cfg(test)]
mod tests;

const INSERT_API_KEY: &str = include_str!("scripts/insert_api_key.sql");
const FIND_API_KEY: &str = include_str!("scripts/find_api_key.sql");
const LIST_API_KEYS: &str = include_str!("scripts/list_api_keys.sql");
const REVOKE_API_KEY: &str = include_str!("scripts/revoke_api_key.sql");
const MAX_API_KEY_TTL: Duration = Duration::from_secs(90 * 24 * 60 * 60);

impl SqliteMessageStore {
    pub(crate) fn create_api_key(
        &mut self,
        namespace: &EntityName,
        application: EntityName,
    ) -> Result<IssuedApiKey, StoreError> {
        self.create_api_key_audited(namespace, application, None)
    }

    pub(super) fn create_api_key_audited(
        &mut self,
        namespace: &EntityName,
        application: EntityName,
        audit: Option<&Audit>,
    ) -> Result<IssuedApiKey, StoreError> {
        self.insert_api_key(namespace, application, None, audit)
    }

    pub(super) fn issue_api_key(
        &mut self,
        namespace: &EntityName,
        application: EntityName,
        ttl: Duration,
        audit: &Audit,
    ) -> Result<IssuedApiKey, StoreError> {
        if !(Duration::from_secs(1)..=MAX_API_KEY_TTL).contains(&ttl) {
            return Err(StoreError::InvalidApiKeyLifetime);
        }
        self.insert_api_key(namespace, application, Some(ttl), Some(audit))
    }

    fn insert_api_key(
        &mut self,
        namespace: &EntityName,
        application: EntityName,
        ttl: Option<Duration>,
        audit: Option<&Audit>,
    ) -> Result<IssuedApiKey, StoreError> {
        let credential = ApiKey::generate().map_err(StoreError::GenerateApiKey)?;
        let digest = credential.digest();
        let id = credential.id();
        let key_id = id.to_wire_string();
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::InsertApiKey)?;
        require_namespace(&tx, namespace)?;
        let created_at_ms = system_time_to_unix_ms(SystemTime::now())?;
        let created_at = unix_ms_to_system_time(created_at_ms)?;
        let expires_at = ttl
            .map(|ttl| {
                created_at
                    .checked_add(ttl)
                    .ok_or(StoreError::TimestampOutOfRange)
            })
            .transpose()?;
        let expires_at_ms = expires_at.map(system_time_to_unix_ms).transpose()?;
        let expires_at = expires_at_ms.map(unix_ms_to_system_time).transpose()?;
        tx.execute(
            INSERT_API_KEY,
            params![
                key_id,
                namespace.as_str(),
                application.as_str(),
                digest.as_bytes().as_slice(),
                created_at_ms,
                expires_at_ms,
            ],
        )
        .map_err(StoreError::InsertApiKey)?;
        if let Some(audit) = audit {
            audit.write(&tx)?;
        }
        tx.commit().map_err(StoreError::InsertApiKey)?;

        tracing::info!(
            namespace = namespace.as_str(),
            application = application.as_str(),
            credential_id = key_id,
            "API key issued"
        );
        Ok(IssuedApiKey {
            info: ApiKeyInfo {
                id,
                namespace: namespace.clone(),
                application,
                created_at,
                revoked_at: None,
                expires_at,
            },
            credential,
        })
    }

    pub(crate) fn authenticate_api_key(
        &self,
        id: ApiKeyId,
        candidate_digest: &SecretDigest,
    ) -> Result<Option<ApiKeyIdentity>, StoreError> {
        let row = self
            .connection
            .query_row(FIND_API_KEY, [id.to_wire_string()], |row| {
                Ok((
                    row.get::<_, String>("namespace")?,
                    RawApiKeyMetadata::from_row(row)?,
                    row.get::<_, Vec<u8>>("secret_digest")?,
                ))
            })
            .optional()
            .map_err(StoreError::ReadApiKey)?;
        let Some((namespace, metadata, digest)) = row else {
            return Ok(None);
        };
        let namespace = namespace
            .parse()
            .map_err(|error| StoreError::invalid_stored_data("api_keys.namespace", Some(error)))?;
        let info = metadata.into_info(id, namespace)?;
        let digest = SecretDigest::from_bytes(
            digest
                .try_into()
                .map_err(|_| StoreError::invalid_stored_data("api_keys.secret_digest", None))?,
        );
        let matches = digest.matches(candidate_digest);
        let live = info.revoked_at.is_none()
            && info
                .expires_at
                .is_none_or(|expires_at| SystemTime::now() < expires_at);
        Ok((matches && live).then_some(ApiKeyIdentity {
            namespace: info.namespace,
            application: info.application,
            key_id: id,
            expires_at: info.expires_at,
        }))
    }

    pub(super) fn api_key_is_active(&self, id: ApiKeyId) -> Result<bool, StoreError> {
        let now = system_time_to_unix_ms(SystemTime::now())?;
        self.connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM api_keys
                 WHERE id = ?1 AND revoked_at_unix_ms IS NULL
                   AND (expires_at_unix_ms IS NULL OR expires_at_unix_ms > ?2))",
                params![id.to_wire_string(), now],
                |row| row.get(0),
            )
            .map_err(StoreError::ReadApiKey)
    }

    pub(crate) fn revoke_api_key(
        &mut self,
        namespace: &EntityName,
        id: ApiKeyId,
    ) -> Result<(), StoreError> {
        self.revoke_api_key_audited(namespace, id, None)
    }

    pub(super) fn revoke_api_key_audited(
        &mut self,
        namespace: &EntityName,
        id: ApiKeyId,
        audit: Option<&Audit>,
    ) -> Result<(), StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(StoreError::RevokeApiKey)?;
        require_namespace(&tx, namespace)?;
        let now = system_time_to_unix_ms(SystemTime::now())?;
        let key_id = id.to_wire_string();
        let affected = tx
            .execute(REVOKE_API_KEY, params![now, namespace.as_str(), key_id])
            .map_err(StoreError::RevokeApiKey)?;
        if affected == 0 {
            return Err(StoreError::ApiKeyNotFound);
        }
        if let Some(audit) = audit {
            audit.write(&tx)?;
        }
        tx.commit().map_err(StoreError::RevokeApiKey)?;
        tracing::info!(
            namespace = namespace.as_str(),
            credential_id = key_id,
            "API key revocation confirmed"
        );
        Ok(())
    }

    pub(crate) fn list_api_keys(
        &mut self,
        namespace: &EntityName,
        after: Option<ApiKeyId>,
        limit: usize,
    ) -> Result<Page<ApiKeyInfo, ApiKeyId>, StoreError> {
        let fetch_limit = page_fetch_limit(limit)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .map_err(StoreError::ReadApiKey)?;
        require_namespace(&tx, namespace)?;
        let mut items = Vec::new();
        {
            let mut statement = tx.prepare(LIST_API_KEYS).map_err(StoreError::ReadApiKey)?;
            let after = after.map(ApiKeyId::to_wire_string);
            let rows = statement
                .query_map(
                    params![
                        namespace.as_str(),
                        after.as_deref().unwrap_or(""),
                        fetch_limit
                    ],
                    |row| {
                        Ok((
                            row.get::<_, String>("id")?,
                            RawApiKeyMetadata::from_row(row)?,
                        ))
                    },
                )
                .map_err(StoreError::ReadApiKey)?;
            for row in rows {
                let (id, metadata) = row.map_err(StoreError::ReadApiKey)?;
                let id = ApiKeyId::try_from_wire(&id)
                    .map_err(|_| StoreError::invalid_stored_data("api_keys.id", None))?;
                items.push(metadata.into_info(id, namespace.clone())?);
            }
        }
        tx.commit().map_err(StoreError::ReadApiKey)?;
        let next_after = if items.len() > limit {
            items.truncate(limit);
            items.last().map(|info| info.id)
        } else {
            None
        };
        Ok(Page::new(items, next_after))
    }
}

struct RawApiKeyMetadata {
    application: String,
    created_at_ms: i64,
    revoked_at_ms: Option<i64>,
    expires_at_ms: Option<i64>,
}

impl RawApiKeyMetadata {
    fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            application: row.get("application")?,
            created_at_ms: row.get("created_at_unix_ms")?,
            revoked_at_ms: row.get("revoked_at_unix_ms")?,
            expires_at_ms: row.get("expires_at_unix_ms")?,
        })
    }

    fn into_info(self, id: ApiKeyId, namespace: EntityName) -> Result<ApiKeyInfo, StoreError> {
        let application = self.application.parse().map_err(|error| {
            StoreError::invalid_stored_data("api_keys.application", Some(error))
        })?;
        let created_at = unix_ms_to_system_time(self.created_at_ms)
            .map_err(|_| StoreError::invalid_stored_data("api_keys.created_at_unix_ms", None))?;
        let revoked_at = self
            .revoked_at_ms
            .map(|revoked| {
                let invalid =
                    || StoreError::invalid_stored_data("api_keys.revoked_at_unix_ms", None);
                if revoked < self.created_at_ms {
                    return Err(invalid());
                }
                unix_ms_to_system_time(revoked).map_err(|_| invalid())
            })
            .transpose()?;
        let expires_at = self
            .expires_at_ms
            .map(|expires_at| {
                let invalid =
                    || StoreError::invalid_stored_data("api_keys.expires_at_unix_ms", None);
                if expires_at <= self.created_at_ms {
                    return Err(invalid());
                }
                unix_ms_to_system_time(expires_at).map_err(|_| invalid())
            })
            .transpose()?;
        Ok(ApiKeyInfo {
            id,
            namespace,
            application,
            created_at,
            revoked_at,
            expires_at,
        })
    }
}

impl super::actor::MessageStoreHandle {
    pub(in crate::broker) async fn create_api_key_audited(
        &self,
        namespace: EntityName,
        application: EntityName,
        audit: Audit,
    ) -> Result<IssuedApiKey, StoreError> {
        self.execute_on_worker("create_api_key", move |store| {
            store.create_api_key_audited(&namespace, application, Some(&audit))
        })
        .await
    }

    pub(in crate::broker) async fn issue_authorized_key(
        &self,
        policy: watch::Receiver<Arc<Snapshot>>,
        namespace: EntityName,
        application: EntityName,
        ttl: Duration,
        audit: Audit,
    ) -> Result<Option<IssuedApiKey>, StoreError> {
        self.execute_on_worker("issue_api_key", move |store| {
            if !policy
                .borrow()
                .authorization
                .contains_application(&namespace, &application)
            {
                return Ok(None);
            }
            store
                .issue_api_key(&namespace, application, ttl, &audit)
                .map(Some)
        })
        .await
    }

    #[cfg(unix)]
    pub(in crate::broker) async fn list_api_keys_audited(
        &self,
        namespace: EntityName,
        after: Option<ApiKeyId>,
        limit: usize,
        audit: Audit,
    ) -> Result<Page<ApiKeyInfo, ApiKeyId>, StoreError> {
        self.execute_on_worker("list_api_keys", move |store| {
            let page = store.list_api_keys(&namespace, after, limit)?;
            store.audit(&audit)?;
            Ok(page)
        })
        .await
    }
}
