SELECT id, message_id, attempt_count, dead_letter_reason, dead_lettered_at_unix_ms, retry_max_attempts
FROM deliveries
WHERE namespace = ?1
  AND target_kind = ?2
  AND target_name = ?3
  AND subscription_name IS ?4
  AND state = 'dead_lettered'
  AND NOT EXISTS (
    SELECT 1 FROM admin_redrives r
    WHERE r.source_delivery = deliveries.id AND r.removed_at_ms IS NOT NULL
  )
ORDER BY dead_lettered_at_unix_ms DESC, id DESC
LIMIT ?5;
