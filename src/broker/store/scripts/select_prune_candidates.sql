SELECT m.id, m.deduplication_key IS NOT NULL OR EXISTS (
    SELECT 1 FROM publish_deduplication p
    WHERE p.namespace = m.namespace AND p.target_kind = m.target_kind
      AND p.target_name = m.target_name AND p.message_id = m.id
)
FROM messages m
WHERE m.namespace = ?1 AND m.id > ?2
ORDER BY m.id
LIMIT ?3;
