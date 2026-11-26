UPDATE deliveries
SET lease_expires_at_unix_ms = MIN(
    MAX(lease_expires_at_unix_ms, ?1),
    COALESCE(
        (
            SELECT m.expires_at_unix_ms
            FROM messages AS m
            WHERE m.id = deliveries.message_id
              AND m.namespace = deliveries.namespace
        ),
        9223372036854775807
    )
)
WHERE namespace = ?2
  AND id = ?3
  AND state = 'leased'
  AND lease_token = ?4
  AND lease_expires_at_unix_ms > ?5
RETURNING lease_expires_at_unix_ms;
