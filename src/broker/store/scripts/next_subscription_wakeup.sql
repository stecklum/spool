SELECT (
    SELECT MIN(lease_expires_at_unix_ms)
    FROM deliveries INDEXED BY deliveries_expired_subscription
    WHERE namespace = ?1 AND target_kind = 'topic' AND target_name = ?2 AND subscription_name = ?5
      AND state = 'leased' AND lease_expires_at_unix_ms > ?3
), (
    SELECT MIN(available_at_unix_ms)
    FROM deliveries INDEXED BY deliveries_receive_subscription
    WHERE namespace = ?1 AND target_kind = 'topic' AND target_name = ?2 AND subscription_name = ?5
      AND state = 'available' AND available_at_unix_ms > ?4 AND attempt_count < retry_max_attempts
      AND (message_expires_at_unix_ms IS NULL OR message_expires_at_unix_ms > available_at_unix_ms)
);
