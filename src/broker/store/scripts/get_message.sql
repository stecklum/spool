SELECT
    id,
    target_kind,
    target_name,
    subject,
    content_type,
    payload,
    headers_json,
    correlation_id,
    deduplication_key, ordering_key,
    accepted_at_unix_ms,
    ttl_ms,
    expires_at_unix_ms,
    scheduled_at_unix_ms
FROM messages
WHERE namespace = ?1
  AND id = ?2;
