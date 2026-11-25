CREATE UNIQUE INDEX messages_publish_identity
ON messages (namespace, target_kind, target_name, id);

CREATE TABLE deliveries (
    id INTEGER PRIMARY KEY AUTOINCREMENT CHECK (id > 0),

    namespace  TEXT NOT NULL,
    message_id INTEGER NOT NULL,

    target_kind       TEXT NOT NULL CHECK (target_kind IN ('queue', 'topic')),
    target_name       TEXT NOT NULL,
    subscription_name TEXT,

    queue_name TEXT GENERATED ALWAYS AS (
        CASE WHEN target_kind = 'queue' THEN target_name END
    ) VIRTUAL,

    state TEXT NOT NULL DEFAULT 'available'
        CHECK (state IN ('available', 'leased', 'completed', 'dead_lettered')),
    attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    available_at_unix_ms INTEGER NOT NULL CHECK (available_at_unix_ms >= 0),

    CHECK (
        (target_kind = 'queue' AND subscription_name IS NULL)
        OR (target_kind = 'topic' AND subscription_name IS NOT NULL)
    ),

    FOREIGN KEY (namespace, target_kind, target_name, message_id)
        REFERENCES messages (namespace, target_kind, target_name, id) ON DELETE RESTRICT,
    FOREIGN KEY (namespace, queue_name)
        REFERENCES queues (namespace, name) ON DELETE RESTRICT,
    FOREIGN KEY (namespace, target_name, subscription_name)
        REFERENCES subscriptions (namespace, topic_name, name) ON DELETE RESTRICT
) STRICT;

CREATE UNIQUE INDEX deliveries_queue_once
ON deliveries (message_id)
WHERE target_kind = 'queue';

CREATE UNIQUE INDEX deliveries_subscription_once
ON deliveries (message_id, subscription_name)
WHERE target_kind = 'topic';

CREATE INDEX deliveries_by_message ON deliveries (message_id);

CREATE TABLE publish_deduplication (
    namespace         TEXT NOT NULL,
    target_kind       TEXT NOT NULL CHECK (target_kind IN ('queue', 'topic')),
    target_name       TEXT NOT NULL,
    deduplication_key TEXT NOT NULL,
    message_id        INTEGER NOT NULL,

    PRIMARY KEY (namespace, target_kind, target_name, deduplication_key),
    FOREIGN KEY (namespace, target_kind, target_name, message_id)
        REFERENCES messages (namespace, target_kind, target_name, id) ON DELETE RESTRICT
) STRICT;
