UPDATE deliveries
SET lease_expires_at_unix_ms = MAX(lease_expires_at_unix_ms, ?1)
WHERE namespace = ?2
  AND id = ?3
  AND state = 'leased'
  AND lease_token = ?4
  AND lease_expires_at_unix_ms > ?5
RETURNING lease_expires_at_unix_ms;
