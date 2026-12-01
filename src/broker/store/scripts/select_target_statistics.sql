SELECT
    count(*) FILTER (WHERE state = 'available'),
    count(*) FILTER (
        WHERE state = 'available' AND available_at_unix_ms <= ?5 AND attempt_count < 5
          AND (message_expires_at_unix_ms IS NULL OR message_expires_at_unix_ms > ?5)
    ),
    count(*) FILTER (
        WHERE state = 'available' AND available_at_unix_ms > ?5 AND attempt_count < 5
          AND (message_expires_at_unix_ms IS NULL OR message_expires_at_unix_ms > ?5)
    ),
    count(*) FILTER (WHERE state = 'leased'),
    count(*) FILTER (WHERE state = 'leased' AND lease_expires_at_unix_ms <= ?5),
    count(*) FILTER (WHERE state = 'completed'),
    count(*) FILTER (
        WHERE state = 'dead_lettered' AND NOT EXISTS (
            SELECT 1 FROM admin_redrives r
            WHERE r.source_delivery = deliveries.id AND r.removed_at_ms IS NOT NULL
        )
    ),
    count(*) FILTER (WHERE state IN ('available', 'leased') AND message_expires_at_unix_ms <= ?5)
FROM deliveries
WHERE namespace = ?1 AND target_kind = ?2 AND target_name = ?3 AND subscription_name IS ?4;
