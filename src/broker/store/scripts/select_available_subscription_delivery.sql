SELECT id, message_id, attempt_count
FROM deliveries
WHERE namespace = ?1
  AND target_kind = 'topic'
  AND target_name = ?2
  AND subscription_name = ?3
  AND state = 'available'
  AND available_at_unix_ms <= ?4
ORDER BY available_at_unix_ms ASC, id ASC
LIMIT 1;
