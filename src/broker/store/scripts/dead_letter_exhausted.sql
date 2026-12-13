UPDATE deliveries
SET state = 'dead_lettered',
    dead_letter_reason = 'max_attempts',
    dead_lettered_at_unix_ms = ?5
WHERE id IN (
    SELECT id FROM deliveries
    WHERE namespace = ?1
      AND target_kind = ?2
      AND target_name = ?3
      AND subscription_name IS ?4
      AND state = 'available'
      AND attempt_count >= retry_max_attempts
    LIMIT ?6
);
