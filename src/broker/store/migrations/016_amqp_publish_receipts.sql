CREATE TABLE amqp_publish_receipts (
    id TEXT PRIMARY KEY NOT NULL,
    namespace TEXT NOT NULL REFERENCES namespaces(name) ON DELETE CASCADE,
    application TEXT NOT NULL,
    target_kind TEXT NOT NULL CHECK (target_kind IN ('queue', 'topic')),
    target_name TEXT NOT NULL,
    message_id INTEGER NOT NULL,
    accepted_at_unix_ms INTEGER NOT NULL,
    delivery_count INTEGER NOT NULL CHECK (delivery_count > 0),
    created INTEGER NOT NULL CHECK (created IN (0, 1)),
    expires_at_unix_ms INTEGER NOT NULL
);
CREATE INDEX amqp_publish_receipts_expiry ON amqp_publish_receipts(expires_at_unix_ms);
