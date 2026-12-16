UPDATE deliveries
SET state = 'leased', lease_token = ?1, lease_expires_at_unix_ms = ?2, attempt_count = ?3,
    lease_owner_application = ?7
WHERE namespace = ?4
  AND id = ?5
  AND state = 'available' AND ordering_blocked = 0
  AND available_at_unix_ms <= ?6;
