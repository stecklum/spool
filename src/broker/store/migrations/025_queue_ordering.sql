-- Delivery IDs are allocated in acceptance order, independent of wall clock.
-- Existing messages have no key and remain independently reservable.
ALTER TABLE messages ADD COLUMN ordering_key TEXT
    CHECK (ordering_key IS NULL OR target_kind = 'queue');
ALTER TABLE deliveries ADD COLUMN ordering_key TEXT
    CHECK (ordering_key IS NULL OR target_kind = 'queue');
ALTER TABLE deliveries ADD COLUMN ordering_blocked INTEGER NOT NULL DEFAULT 0
    CHECK (ordering_blocked = 0 OR (ordering_blocked = 1 AND ordering_key IS NOT NULL AND state <> 'leased'));

CREATE INDEX deliveries_ordering_pending
ON deliveries (namespace, target_name, ordering_key, id)
WHERE ordering_key IS NOT NULL AND state IN ('available', 'leased');

-- A long blocked prefix must not make unrelated ready work expensive to find.
-- Retain the original index for management queries including scheduled followers.
CREATE INDEX deliveries_receive_queue_heads
ON deliveries (namespace, target_name, available_at_unix_ms, id)
WHERE state = 'available' AND target_kind = 'queue' AND ordering_blocked = 0;

-- All settlement and recovery paths advance the head in the same transaction.
-- A blocked follower can itself expire; it must never promote its successor.
CREATE TRIGGER advance_queue_order AFTER UPDATE OF state ON deliveries
WHEN OLD.ordering_key IS NOT NULL AND OLD.ordering_blocked = 0
    AND OLD.state IN ('available', 'leased') AND NEW.state IN ('completed', 'dead_lettered')
BEGIN
    UPDATE deliveries SET ordering_blocked = 0 WHERE id = (
        SELECT id FROM deliveries
        WHERE namespace = OLD.namespace AND target_name = OLD.target_name
          AND ordering_key = OLD.ordering_key AND state IN ('available', 'leased')
        ORDER BY id LIMIT 1
    );
END;
