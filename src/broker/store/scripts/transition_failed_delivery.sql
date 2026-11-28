UPDATE deliveries
SET state = ?1,
    available_at_unix_ms = COALESCE(?2, available_at_unix_ms),
    lease_token = NULL,
    lease_expires_at_unix_ms = NULL,
    lease_owner_application = NULL,
    dead_letter_reason = ?3,
    dead_lettered_at_unix_ms = ?4
WHERE namespace = ?5
  AND id = ?6
  AND state = 'leased'
  AND lease_token = ?7
  AND lease_expires_at_unix_ms = ?8
  AND attempt_count = ?9;
