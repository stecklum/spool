SELECT message_id
FROM publish_deduplication
WHERE namespace = ?1 AND target_kind = ?2 AND target_name = ?3 AND deduplication_key = ?4;
