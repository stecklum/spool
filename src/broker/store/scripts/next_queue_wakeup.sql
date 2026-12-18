-- Seek each deadline independently. A blocked follower has no wake-up
-- deadline of its own. Its promotion wakes consumers of this queue.
SELECT (
    SELECT MIN(lease_expires_at_unix_ms)
    FROM deliveries INDEXED BY deliveries_expired_queue
    WHERE namespace = ?1 AND target_kind = 'queue' AND target_name = ?2
      AND state = 'leased' AND lease_expires_at_unix_ms > ?3
), (
    SELECT MIN(deadline) FROM (
        SELECT MIN(available_at_unix_ms) AS deadline
        FROM deliveries INDEXED BY deliveries_receive_queue_heads
        WHERE namespace = ?1 AND target_kind = 'queue' AND target_name = ?2
          AND state = 'available' AND ordering_blocked = 0 AND available_at_unix_ms > ?4
          AND attempt_count < retry_max_attempts
          AND (ordering_key IS NOT NULL OR message_expires_at_unix_ms IS NULL
               OR message_expires_at_unix_ms > available_at_unix_ms)
        UNION ALL
        SELECT MIN(message_expires_at_unix_ms)
        FROM deliveries INDEXED BY deliveries_ordering_retry_expiry
        WHERE namespace = ?1 AND target_kind = 'queue' AND target_name = ?2
          AND state = 'available' AND ordering_blocked = 0 AND ordering_key IS NOT NULL
          AND message_expires_at_unix_ms <= available_at_unix_ms AND message_expires_at_unix_ms > ?4
    )
);
