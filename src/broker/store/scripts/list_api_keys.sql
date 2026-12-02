SELECT id, application, created_at_unix_ms, revoked_at_unix_ms, expires_at_unix_ms
FROM api_keys
WHERE namespace = ?1 AND id > ?2
ORDER BY id ASC
LIMIT ?3;
