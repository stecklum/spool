INSERT INTO deliveries (
    namespace, message_id, target_kind, target_name, subscription_name,
    state, attempt_count, available_at_unix_ms, message_expires_at_unix_ms, pause_offset_at_publish_ms
)
VALUES (?1, ?2, ?3, ?4, ?5, 'available', 0, ?6, ?7, ?8);
