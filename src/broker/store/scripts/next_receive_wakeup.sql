-- Seek each deadline independently. Blocked followers have no wake-up
-- deadline of their own. Promotion wakes receivers of this target.
-- Literal kinds let SQLite use the two existing partial lease indexes.
SELECT CASE ?2
    WHEN 'queue' THEN (
        SELECT MIN(lease_expires_at_unix_ms)
        FROM deliveries INDEXED BY deliveries_expired_queue
        WHERE namespace = ?1 AND target_kind = 'queue' AND target_name = ?3
          AND state = 'leased' AND lease_expires_at_unix_ms > ?5
    ) ELSE (
        SELECT MIN(lease_expires_at_unix_ms)
        FROM deliveries INDEXED BY deliveries_expired_subscription
        WHERE namespace = ?1 AND target_kind = 'topic' AND target_name = ?3 AND subscription_name = ?4
          AND state = 'leased' AND lease_expires_at_unix_ms > ?5
    )
END, (
    SELECT MIN(deadline) FROM (
        SELECT MIN(available_at_unix_ms) AS deadline
        FROM deliveries INDEXED BY deliveries_receive_heads
        WHERE namespace = ?1 AND target_kind = ?2 AND target_name = ?3 AND subscription_name IS ?4
          AND state = 'available' AND ordering_blocked = 0 AND available_at_unix_ms > ?6
          AND attempt_count < retry_max_attempts
          AND (ordering_key IS NOT NULL OR message_expires_at_unix_ms IS NULL
               OR message_expires_at_unix_ms > available_at_unix_ms)
        UNION ALL
        SELECT MIN(message_expires_at_unix_ms)
        FROM deliveries INDEXED BY deliveries_ordering_retry_expiry
        WHERE namespace = ?1 AND target_kind = ?2 AND target_name = ?3 AND subscription_name IS ?4
          AND state = 'available' AND ordering_blocked = 0 AND ordering_key IS NOT NULL
          AND message_expires_at_unix_ms <= available_at_unix_ms AND message_expires_at_unix_ms > ?6
    )
);
