SELECT namespace, application, secret_digest, created_at_unix_ms, revoked_at_unix_ms,
       expires_at_unix_ms
FROM api_keys
WHERE id = ?1;
