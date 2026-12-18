SELECT
    d.id AS delivery_id,
    d.attempt_count, d.retry_max_attempts,
    m.id,
    m.target_kind,
    m.target_name,
    m.subject,
    m.content_type,
    m.payload,
    m.headers_json,
    m.correlation_id,
    m.deduplication_key, m.ordering_key,
    m.accepted_at_unix_ms,
    m.ttl_ms,
    m.expires_at_unix_ms,
    d.message_expires_at_unix_ms AS delivery_expiration_ms,
    m.scheduled_at_unix_ms
FROM deliveries AS d INDEXED BY deliveries_receive_heads
LEFT JOIN messages AS m
    ON m.id = d.message_id
   AND m.namespace = d.namespace
   AND m.target_kind = d.target_kind
   AND m.target_name = d.target_name
WHERE d.namespace = ?1
  AND d.target_kind = ?2
  AND d.target_name = ?3
  AND d.subscription_name IS ?4
  AND d.state = 'available' AND d.ordering_blocked = 0
  AND d.attempt_count < d.retry_max_attempts
  AND (d.message_expires_at_unix_ms IS NULL OR d.message_expires_at_unix_ms > ?5)
  AND d.available_at_unix_ms <= ?5
ORDER BY d.available_at_unix_ms ASC, d.id ASC
LIMIT ?6;
