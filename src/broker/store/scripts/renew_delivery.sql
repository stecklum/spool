UPDATE deliveries
SET lease_expires_at_unix_ms = MIN(
    MAX(lease_expires_at_unix_ms, ?1),
    COALESCE(
        MIN(message_expires_at_unix_ms, 9223372036854775807 - ?6) + ?6,
        9223372036854775807
    )
)
WHERE namespace = ?2
  AND id = ?3
  AND state = 'leased'
  AND lease_token = ?4
  AND lease_expires_at_unix_ms > ?5
RETURNING lease_expires_at_unix_ms;
