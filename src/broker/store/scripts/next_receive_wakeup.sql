SELECT MIN(
    CASE d.state
        WHEN 'available' THEN d.available_at_unix_ms
        WHEN 'leased' THEN d.lease_expires_at_unix_ms
    END
)
FROM deliveries AS d
LEFT JOIN messages AS m
    ON m.id = d.message_id
   AND m.namespace = d.namespace
   AND m.target_kind = d.target_kind
   AND m.target_name = d.target_name
WHERE d.namespace = ?1
  AND d.target_kind = ?2
  AND d.target_name = ?3
  AND d.subscription_name IS ?4
  AND (
      (d.state = 'leased' AND d.lease_expires_at_unix_ms > ?5)
      OR
      (
          d.state = 'available'
          AND d.available_at_unix_ms > ?5
          AND d.attempt_count < ?6
          AND (m.expires_at_unix_ms IS NULL OR m.expires_at_unix_ms > d.available_at_unix_ms)
      )
  );
