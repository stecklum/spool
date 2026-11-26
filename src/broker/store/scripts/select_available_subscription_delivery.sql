SELECT d.id, d.message_id, d.attempt_count, m.id, m.expires_at_unix_ms
FROM deliveries AS d
LEFT JOIN messages AS m
    ON m.id = d.message_id
   AND m.namespace = d.namespace
   AND m.target_kind = d.target_kind
   AND m.target_name = d.target_name
WHERE d.namespace = ?1
  AND d.target_kind = 'topic'
  AND d.target_name = ?2
  AND d.subscription_name = ?3
  AND d.state = 'available'
  AND d.available_at_unix_ms <= ?4
ORDER BY d.available_at_unix_ms ASC, d.id ASC
LIMIT ?5;
