UPDATE deliveries
SET state = 'dead_lettered',
    lease_token = NULL,
    lease_expires_at_unix_ms = NULL,
    lease_owner_application = NULL,
    dead_letter_reason = 'ttl_expired',
    dead_lettered_at_unix_ms = ?5
WHERE namespace = ?1
  AND target_kind = ?2
  AND target_name = ?3
  AND subscription_name IS ?4
  AND state IN ('available', 'leased')
  AND message_id IN (
      SELECT id
      FROM messages
      WHERE namespace = ?1
        AND target_kind = ?2
        AND target_name = ?3
        AND expires_at_unix_ms IS NOT NULL
        AND expires_at_unix_ms <= ?5
  );
