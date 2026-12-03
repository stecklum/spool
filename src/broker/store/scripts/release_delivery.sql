UPDATE deliveries
SET state = 'available',
    available_at_unix_ms = ?1,
    attempt_count = attempt_count - 1,
    lease_token = NULL,
    lease_expires_at_unix_ms = NULL,
    lease_owner_application = NULL
WHERE namespace = ?2
  AND id = ?3
  AND lease_token = ?4
  AND state = 'leased'
  AND attempt_count > 0
  AND lease_expires_at_unix_ms > ?1
  AND (message_expires_at_unix_ms IS NULL OR message_expires_at_unix_ms > ?1);
