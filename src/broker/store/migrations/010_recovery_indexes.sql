ALTER TABLE deliveries
ADD COLUMN message_expires_at_unix_ms INTEGER
CHECK (message_expires_at_unix_ms IS NULL OR message_expires_at_unix_ms > 0);

UPDATE deliveries
SET message_expires_at_unix_ms = (
    SELECT expires_at_unix_ms
    FROM messages
    WHERE messages.id = deliveries.message_id
);

CREATE INDEX deliveries_active_ttl
ON deliveries (namespace, target_kind, target_name, subscription_name, message_expires_at_unix_ms)
WHERE state IN ('available', 'leased') AND message_expires_at_unix_ms IS NOT NULL;

CREATE INDEX deliveries_exhausted
ON deliveries (namespace, target_kind, target_name, subscription_name)
WHERE state = 'available' AND attempt_count >= 5;

CREATE TRIGGER deliveries_check_ttl_insert
BEFORE INSERT ON deliveries
WHEN NEW.message_expires_at_unix_ms IS NOT (
    SELECT expires_at_unix_ms FROM messages WHERE id = NEW.message_id
)
BEGIN
    SELECT RAISE(ABORT, 'delivery ttl mismatch');
END;

CREATE TRIGGER deliveries_check_ttl_update
BEFORE UPDATE OF message_id, message_expires_at_unix_ms ON deliveries
WHEN NEW.message_expires_at_unix_ms IS NOT (
    SELECT expires_at_unix_ms FROM messages WHERE id = NEW.message_id
)
BEGIN
    SELECT RAISE(ABORT, 'delivery ttl mismatch');
END;

CREATE TRIGGER messages_sync_delivery_ttl
AFTER UPDATE OF expires_at_unix_ms ON messages
WHEN OLD.expires_at_unix_ms IS NOT NEW.expires_at_unix_ms
BEGIN
    UPDATE deliveries
    SET message_expires_at_unix_ms = NEW.expires_at_unix_ms
    WHERE message_id = NEW.id;
END;
