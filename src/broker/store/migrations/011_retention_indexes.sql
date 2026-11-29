CREATE INDEX messages_by_namespace_id
ON messages (namespace, id);

CREATE INDEX deduplication_by_message
ON publish_deduplication (message_id);
