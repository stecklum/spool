CREATE TABLE delivery_pause_periods (
    id INTEGER PRIMARY KEY,
    namespace TEXT NOT NULL,
    target_kind TEXT NOT NULL,
    target_name TEXT NOT NULL,
    subscription_name TEXT,
    queue_name TEXT GENERATED ALWAYS AS (
        CASE WHEN target_kind = 'queue' THEN target_name END
    ) VIRTUAL,
    started_at_ms INTEGER NOT NULL CHECK (started_at_ms >= 0),
    resumed_at_ms INTEGER CHECK (resumed_at_ms >= started_at_ms),
    prior_paused_ms INTEGER NOT NULL CHECK (prior_paused_ms BETWEEN 0 AND started_at_ms),
    CHECK ((target_kind = 'queue' AND subscription_name IS NULL)
        OR (target_kind = 'topic' AND subscription_name IS NOT NULL)),
    FOREIGN KEY (namespace, queue_name) REFERENCES queues(namespace, name) ON DELETE CASCADE,
    FOREIGN KEY (namespace, target_name, subscription_name)
        REFERENCES subscriptions(namespace, topic_name, name) ON DELETE CASCADE
);

CREATE INDEX delivery_pause_timeline
ON delivery_pause_periods(namespace, target_kind, target_name, subscription_name, started_at_ms DESC, id DESC);

CREATE UNIQUE INDEX one_open_delivery_pause
ON delivery_pause_periods(namespace, target_kind, target_name, coalesce(subscription_name, ''))
WHERE resumed_at_ms IS NULL;

CREATE INDEX delivery_pauses_by_queue ON delivery_pause_periods(namespace, queue_name);
CREATE INDEX delivery_pauses_by_subscription
ON delivery_pause_periods(namespace, target_name, subscription_name);

-- These two indexed delivery deadlines now use the target clock. On upgrade
-- every target's offset is zero, so existing deadlines need no rewrite.
ALTER TABLE deliveries ADD COLUMN pause_offset_at_publish_ms INTEGER NOT NULL DEFAULT 0
CHECK (pause_offset_at_publish_ms >= 0);

DROP TRIGGER deliveries_check_ttl_insert;
DROP TRIGGER deliveries_check_ttl_update;
DROP TRIGGER messages_sync_delivery_ttl;

CREATE TRIGGER deliveries_check_ttl_insert
BEFORE INSERT ON deliveries
WHEN NEW.message_expires_at_unix_ms IS NOT (
    SELECT expires_at_unix_ms - NEW.pause_offset_at_publish_ms FROM messages WHERE id = NEW.message_id
)
BEGIN
    SELECT RAISE(ABORT, 'delivery ttl mismatch');
END;

CREATE TRIGGER deliveries_check_ttl_update
BEFORE UPDATE OF message_id, message_expires_at_unix_ms, pause_offset_at_publish_ms ON deliveries
WHEN NEW.message_expires_at_unix_ms IS NOT (
    SELECT expires_at_unix_ms - NEW.pause_offset_at_publish_ms FROM messages WHERE id = NEW.message_id
)
BEGIN
    SELECT RAISE(ABORT, 'delivery ttl mismatch');
END;

CREATE TRIGGER messages_sync_delivery_ttl
AFTER UPDATE OF acceptance_expires_at_unix_ms, scheduled_at_unix_ms, ttl_ms ON messages
WHEN OLD.expires_at_unix_ms IS NOT NEW.expires_at_unix_ms
BEGIN
    UPDATE deliveries
    SET message_expires_at_unix_ms = NEW.expires_at_unix_ms - pause_offset_at_publish_ms
    WHERE message_id = NEW.id;
END;
