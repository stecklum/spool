INSERT INTO messages (
    namespace,
    target_kind,
    target_name,
    subject,
    content_type,
    payload,
    headers_json,
    correlation_id,
    deduplication_key,
    accepted_at_unix_ms,
    ttl_ms,
    acceptance_expires_at_unix_ms,
    scheduled_at_unix_ms, ordering_key
)
VALUES (
    ?1, ?2, ?3, ?4, ?5,
    ?6, ?7, ?8, ?9, ?10,
    ?11, ?12, ?13, ?14
);
