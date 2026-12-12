SELECT
    count(*) FILTER (WHERE d.state = 'available'),
    count(*) FILTER (
        WHERE d.state = 'available' AND d.available_at_unix_ms <= ?5 AND d.attempt_count < d.retry_max_attempts
          AND (d.message_expires_at_unix_ms IS NULL OR d.message_expires_at_unix_ms > ?5)
    ),
    count(*) FILTER (
        WHERE d.state = 'available' AND d.available_at_unix_ms > ?5 AND d.attempt_count < d.retry_max_attempts
          AND (d.message_expires_at_unix_ms IS NULL OR d.message_expires_at_unix_ms > ?5)
    ),
    count(*) FILTER (WHERE d.state = 'leased'),
    count(*) FILTER (WHERE d.state = 'leased' AND d.lease_expires_at_unix_ms <= ?6),
    count(*) FILTER (WHERE d.state = 'completed'),
    count(*) FILTER (
        WHERE d.state = 'dead_lettered' AND NOT EXISTS (
            SELECT 1 FROM admin_redrives r
            WHERE r.source_delivery = d.id AND r.removed_at_ms IS NOT NULL
        )
    ),
    count(*) FILTER (WHERE d.state IN ('available', 'leased') AND d.message_expires_at_unix_ms <= ?5),
    count(*) FILTER (
        WHERE d.state = 'available' AND d.available_at_unix_ms > ?5 AND d.attempt_count = 0
          AND d.available_at_unix_ms = m.scheduled_at_unix_ms - d.pause_offset_at_publish_ms
          AND (d.message_expires_at_unix_ms IS NULL OR d.message_expires_at_unix_ms > ?5)
    ),
    min(d.available_at_unix_ms) FILTER (
        WHERE d.state = 'available' AND d.available_at_unix_ms <= ?5 AND d.attempt_count < d.retry_max_attempts
          AND (d.message_expires_at_unix_ms IS NULL OR d.message_expires_at_unix_ms > ?5)
    )
FROM deliveries d JOIN messages m ON m.id = d.message_id
WHERE d.namespace = ?1 AND d.target_kind = ?2 AND d.target_name = ?3 AND d.subscription_name IS ?4;
