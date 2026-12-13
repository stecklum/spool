SELECT id, attempt_count, lease_token, lease_expires_at_unix_ms,
       retry_initial_delay_ms, retry_multiplier_tenths, retry_max_delay_ms, retry_max_attempts, target_kind
FROM deliveries
WHERE namespace = ?1
  AND target_kind = 'topic'
  AND target_name = ?2
  AND state = 'leased'
  AND lease_expires_at_unix_ms <= ?3
  AND subscription_name = ?4
LIMIT ?5;
