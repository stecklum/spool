SELECT id, message_id, attempt_count
FROM deliveries
WHERE namespace = ?1
  AND target_kind = 'queue'
  AND target_name = ?2
  AND state = 'available'
  AND available_at_unix_ms <= ?3
ORDER BY available_at_unix_ms ASC, id ASC
LIMIT 1;
