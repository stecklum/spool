UPDATE deliveries
SET state = 'available', available_at_unix_ms = lease_expires_at_unix_ms,
    lease_token = NULL, lease_expires_at_unix_ms = NULL
WHERE namespace = ?1
  AND target_kind = 'queue'
  AND target_name = ?2
  AND state = 'leased'
  AND lease_expires_at_unix_ms <= ?3;
