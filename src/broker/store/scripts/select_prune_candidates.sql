SELECT m.id, m.deduplication_key IS NOT NULL OR EXISTS (
    SELECT 1
    FROM publish_deduplication p
    WHERE p.message_id = m.id
)
FROM messages m
WHERE m.namespace = ?1 AND m.id > ?2
ORDER BY m.id
LIMIT ?3;
