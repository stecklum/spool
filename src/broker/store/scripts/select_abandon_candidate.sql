SELECT id, attempt_count, lease_token, lease_expires_at_unix_ms
FROM deliveries
WHERE namespace = ?1
  AND id = ?2
  AND state = 'leased'
  AND lease_token = ?3
  AND lease_expires_at_unix_ms > ?4;
