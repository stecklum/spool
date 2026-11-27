UPDATE api_keys
SET revoked_at_unix_ms = COALESCE(revoked_at_unix_ms, MAX(created_at_unix_ms, ?1))
WHERE namespace = ?2 AND id = ?3;
