use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};

use super::*;

#[test]
fn store_issues_api_keys_without_persisting_plaintext_secrets() {
    let directory = tempfile::tempdir().unwrap();
    let mut store = SqliteMessageStore::open(&directory.path().join("spool.db")).unwrap();
    let namespace: EntityName = "demo".parse().unwrap();
    let other: EntityName = "other".parse().unwrap();
    let application: EntityName = "export-worker".parse().unwrap();
    assert!(matches!(
        store.create_api_key(&namespace, application.clone()),
        Err(StoreError::NamespaceNotFound)
    ));
    for namespace in [&namespace, &other] {
        store.create_namespace(namespace).unwrap();
    }
    let first = store
        .create_api_key(&namespace, application.clone())
        .unwrap();
    let second = store
        .create_api_key(&namespace, application.clone())
        .unwrap();
    let foreign = store.create_api_key(&other, application.clone()).unwrap();
    assert_ne!(first.info.id, second.info.id);
    for issued in [&first, &second, &foreign] {
        assert_eq!(issued.info.id, issued.credential.id());
        assert_eq!(issued.info.application, application);
        assert!(issued.info.revoked_at.is_none());
        let (stored_namespace, digest): (String, Vec<u8>) = store
            .connection
            .query_row(
                "SELECT namespace, secret_digest FROM api_keys WHERE id = ?1",
                [issued.info.id.to_wire_string()],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        let wire = issued.credential.to_wire_string();
        let (_, encoded_secret) = wire.rsplit_once('.').unwrap();
        let secret = URL_SAFE_NO_PAD.decode(encoded_secret).unwrap();
        assert_eq!(stored_namespace, issued.info.namespace.as_str());
        assert!(digest.as_slice() == issued.credential.digest().as_bytes());
        assert!(digest != secret);
        assert!(digest.as_slice() != wire.as_bytes());
    }

    let columns: Vec<String> = store
        .connection
        .prepare("SELECT name FROM pragma_table_info('api_keys') ORDER BY cid")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(
        columns,
        [
            "id",
            "namespace",
            "application",
            "secret_digest",
            "created_at_unix_ms",
            "revoked_at_unix_ms",
            "expires_at_unix_ms"
        ]
    );
    let mut expected = [first.info.id, second.info.id];
    expected.sort_by_key(|id| id.to_wire_string());
    let (items, cursor) = store
        .list_api_keys(&namespace, None, 1)
        .unwrap()
        .into_parts();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].id, expected[0]);
    assert_eq!(items[0].namespace, namespace);
    assert_eq!(cursor, Some(expected[0]));
    let (items, cursor) = store
        .list_api_keys(&namespace, cursor, 1)
        .unwrap()
        .into_parts();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].id, expected[1]);
    assert_eq!(items[0].namespace, namespace);
    assert_eq!(cursor, None);
    let (items, cursor) = store.list_api_keys(&other, None, 100).unwrap().into_parts();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].id, foreign.info.id);
    assert_eq!(cursor, None);
    for limit in [0, 101] {
        assert!(matches!(
            store.list_api_keys(&namespace, None, limit),
            Err(StoreError::InvalidPageLimit)
        ));
    }
}

#[test]
fn store_authenticates_and_revokes_api_keys_across_restart() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("spool.db");
    let mut store = SqliteMessageStore::open(&path).unwrap();
    let namespace: EntityName = "demo".parse().unwrap();
    let other: EntityName = "other".parse().unwrap();
    let application: EntityName = "export-worker".parse().unwrap();
    store.create_namespace(&namespace).unwrap();
    store.create_namespace(&other).unwrap();
    let first = store
        .create_api_key(&namespace, application.clone())
        .unwrap();
    let second = store
        .create_api_key(&namespace, application.clone())
        .unwrap();
    let first_digest = first.credential.digest();
    let second_digest = second.credential.digest();
    let first_id = first.info.id;
    let second_id = second.info.id;
    let identity = |key_id| ApiKeyIdentity {
        namespace: namespace.clone(),
        application: application.clone(),
        key_id,
        expires_at: None,
    };
    assert_eq!(
        store.authenticate_api_key(first_id, &first_digest).unwrap(),
        Some(identity(first_id))
    );
    assert_eq!(
        store
            .authenticate_api_key(second_id, &second_digest)
            .unwrap(),
        Some(identity(second_id))
    );
    assert_eq!(
        store
            .authenticate_api_key(first_id, &second_digest)
            .unwrap(),
        None
    );
    let unknown = ApiKey::generate().unwrap().id();
    assert_eq!(
        store.authenticate_api_key(unknown, &first_digest).unwrap(),
        None
    );
    assert!(matches!(
        store.revoke_api_key(&namespace, unknown),
        Err(StoreError::ApiKeyNotFound)
    ));
    assert!(matches!(
        store.revoke_api_key(&other, first_id),
        Err(StoreError::ApiKeyNotFound)
    ));
    assert_eq!(
        store.authenticate_api_key(first_id, &first_digest).unwrap(),
        Some(identity(first_id))
    );

    let revocation = |store: &SqliteMessageStore| {
        store
            .connection
            .query_row(
                "SELECT revoked_at_unix_ms FROM api_keys WHERE id = ?1",
                [first_id.to_wire_string()],
                |row| row.get::<_, i64>(0),
            )
            .unwrap()
    };
    store.revoke_api_key(&namespace, first_id).unwrap();
    let revoked_at = revocation(&store);
    assert!(revoked_at >= system_time_to_unix_ms(first.info.created_at).unwrap());
    assert_eq!(
        store.authenticate_api_key(first_id, &first_digest).unwrap(),
        None
    );
    assert_eq!(
        store
            .authenticate_api_key(second_id, &second_digest)
            .unwrap(),
        Some(identity(second_id))
    );
    drop(store);

    let mut reopened = SqliteMessageStore::open(&path).unwrap();
    reopened.revoke_api_key(&namespace, first_id).unwrap();
    assert_eq!(revocation(&reopened), revoked_at);
    assert_eq!(
        reopened
            .authenticate_api_key(first_id, &first_digest)
            .unwrap(),
        None
    );
    assert_eq!(
        reopened
            .authenticate_api_key(second_id, &second_digest)
            .unwrap(),
        Some(identity(second_id))
    );
}

#[test]
fn expiring_api_keys_store_the_deadline_and_reject_expired_credentials() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("spool.db");
    let mut store = SqliteMessageStore::open(&path).unwrap();
    let namespace: EntityName = "demo".parse().unwrap();
    let application: EntityName = "worker".parse().unwrap();
    store.create_namespace(&namespace).unwrap();
    let audit = Audit {
        actor: "unix:20001".into(),
        action: "key.issue",
        target: "demo/worker".into(),
    };
    for ttl in [Duration::ZERO, MAX_API_KEY_TTL + Duration::from_secs(1)] {
        assert!(matches!(
            store.issue_api_key(&namespace, application.clone(), ttl, &audit),
            Err(StoreError::InvalidApiKeyLifetime)
        ));
    }

    let issued = store
        .issue_api_key(&namespace, application.clone(), MAX_API_KEY_TTL, &audit)
        .unwrap();
    let expires_at = issued.info.expires_at.unwrap();
    assert_eq!(
        expires_at.duration_since(issued.info.created_at).unwrap(),
        MAX_API_KEY_TTL
    );
    let id = issued.info.id;
    let digest = issued.credential.digest();
    let identity = store.authenticate_api_key(id, &digest).unwrap().unwrap();
    assert_eq!(identity.expires_at, Some(expires_at));
    assert!(store.api_key_is_active(id).unwrap());
    let (keys, _) = store
        .list_api_keys(&namespace, None, 100)
        .unwrap()
        .into_parts();
    assert_eq!(keys.len(), 1);
    assert_eq!(keys[0].expires_at, Some(expires_at));
    let rows: Vec<(String, String)> = store
        .connection
        .prepare("SELECT actor, target FROM admin_audit WHERE action = 'key.issue'")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(rows, vec![(audit.actor, audit.target)]);

    store
        .connection
        .execute(
            "UPDATE api_keys SET created_at_unix_ms = 1, expires_at_unix_ms = 2 WHERE id = ?1",
            [id.to_wire_string()],
        )
        .unwrap();
    drop(store);
    let store = SqliteMessageStore::open(&path).unwrap();
    assert_eq!(store.authenticate_api_key(id, &digest).unwrap(), None);
    assert!(!store.api_key_is_active(id).unwrap());
}
