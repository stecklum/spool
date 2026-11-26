SELECT id, message_id, attempt_count, dead_letter_reason, dead_lettered_at_unix_ms
FROM deliveries
WHERE namespace = ?1
  AND target_kind = ?2
  AND target_name = ?3
  AND subscription_name IS ?4
  AND state = 'dead_lettered'
ORDER BY dead_lettered_at_unix_ms DESC, id DESC
LIMIT ?5;
