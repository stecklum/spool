INSERT INTO deliveries (
    namespace, message_id, target_kind, target_name, subscription_name,
    state, attempt_count, available_at_unix_ms, message_expires_at_unix_ms, pause_offset_at_publish_ms,
    retry_initial_delay_ms, retry_multiplier_tenths, retry_max_delay_ms, retry_max_attempts
)
SELECT ?1, ?2, ?3, ?4, ?5, 'available', 0, ?6, ?7, ?8,
       initial_delay_ms, multiplier_tenths, max_delay_ms, max_attempts
FROM retry_policies
WHERE namespace=?1 AND target_kind=?3 AND target_name=?4
  AND coalesce(subscription_name,'')=coalesce(?5,'');
