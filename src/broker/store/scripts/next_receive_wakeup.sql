SELECT MIN(
    CASE d.state
        WHEN 'available' THEN MIN(d.available_at_unix_ms, 9223372036854775807 - ?8) + ?8
        WHEN 'leased' THEN d.lease_expires_at_unix_ms
    END
)
FROM deliveries AS d
WHERE d.namespace = ?1
  AND d.target_kind = ?2
  AND d.target_name = ?3
  AND d.subscription_name IS ?4
  AND (
      (d.state = 'leased' AND d.lease_expires_at_unix_ms > ?5)
      OR
      (
          d.state = 'available'
          AND d.available_at_unix_ms > ?7
          AND d.attempt_count < ?6
          AND (d.message_expires_at_unix_ms IS NULL OR d.message_expires_at_unix_ms > d.available_at_unix_ms)
      )
  );
