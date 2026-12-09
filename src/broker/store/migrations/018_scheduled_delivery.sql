-- Keep the acceptance-based TTL constraint for the original column without rewriting message rows.
ALTER TABLE messages RENAME COLUMN expires_at_unix_ms TO acceptance_expires_at_unix_ms;

ALTER TABLE messages ADD COLUMN scheduled_at_unix_ms INTEGER
CHECK (
    scheduled_at_unix_ms IS NULL OR (
        scheduled_at_unix_ms > accepted_at_unix_ms
        AND scheduled_at_unix_ms - accepted_at_unix_ms <= 2592000000
        AND scheduled_at_unix_ms <= 9223372036854775807 - COALESCE(ttl_ms, 0)
    )
);

ALTER TABLE messages ADD COLUMN expires_at_unix_ms INTEGER
GENERATED ALWAYS AS (
    CASE WHEN scheduled_at_unix_ms IS NULL
         THEN acceptance_expires_at_unix_ms
         ELSE scheduled_at_unix_ms + ttl_ms
    END
) VIRTUAL;

DROP INDEX messages_by_expiry;
CREATE INDEX messages_by_expiry
ON messages (namespace, target_kind, target_name, expires_at_unix_ms, id)
WHERE expires_at_unix_ms IS NOT NULL;

CREATE INDEX messages_by_target_schedule
ON messages (namespace, target_kind, target_name, scheduled_at_unix_ms, id)
WHERE scheduled_at_unix_ms IS NOT NULL;

DROP TRIGGER deliveries_check_ttl_insert;
DROP TRIGGER deliveries_check_ttl_update;
DROP TRIGGER messages_sync_delivery_ttl;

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
AFTER UPDATE OF acceptance_expires_at_unix_ms, scheduled_at_unix_ms, ttl_ms ON messages
WHEN OLD.expires_at_unix_ms IS NOT NEW.expires_at_unix_ms
BEGIN
    UPDATE deliveries
    SET message_expires_at_unix_ms = NEW.expires_at_unix_ms
    WHERE message_id = NEW.id;
END;
