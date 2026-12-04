SELECT id, attempt_count, lease_token, lease_expires_at_unix_ms
FROM deliveries
WHERE namespace = ?1
  AND target_kind = 'topic'
  AND target_name = ?2
  AND state = 'leased'
  AND lease_expires_at_unix_ms <= ?3
  AND subscription_name = ?4
LIMIT ?5;
