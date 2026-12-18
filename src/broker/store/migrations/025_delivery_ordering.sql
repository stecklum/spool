-- Delivery IDs are allocated in acceptance order, independent of wall clock.
-- Existing messages have no key and remain independently reservable.
ALTER TABLE messages ADD COLUMN ordering_key TEXT;
ALTER TABLE deliveries ADD COLUMN ordering_key TEXT;
ALTER TABLE deliveries ADD COLUMN ordering_blocked INTEGER NOT NULL DEFAULT 0
    CHECK (ordering_blocked = 0 OR (ordering_blocked = 1 AND ordering_key IS NOT NULL AND state <> 'leased'));

-- The full delivery target scopes a key. NULL subscription_name denotes a
-- queue. Match it with IS in all lookups, including trigger comparisons.
CREATE INDEX deliveries_ordering_pending
ON deliveries (namespace, target_kind, target_name, subscription_name, ordering_key, id)
WHERE ordering_key IS NOT NULL AND state IN ('available', 'leased');

-- A long blocked prefix must not make unrelated ready work expensive to find.
-- Retain the original indexes for management queries including scheduled followers.
CREATE INDEX deliveries_receive_heads
ON deliveries (namespace, target_kind, target_name, subscription_name, available_at_unix_ms, id)
WHERE state = 'available' AND ordering_blocked = 0;

-- A retry can outlive its TTL. Only these heads need an earlier wake-up
-- to unblock a successor. Do not scan the TTLs of blocked followers.
CREATE INDEX deliveries_ordering_retry_expiry
ON deliveries (namespace, target_kind, target_name, subscription_name, message_expires_at_unix_ms)
WHERE state = 'available' AND ordering_blocked = 0
    AND ordering_key IS NOT NULL AND message_expires_at_unix_ms <= available_at_unix_ms;

-- All settlement and recovery paths advance the head in the same transaction.
-- A blocked follower can itself expire; it must never promote its successor.
CREATE TRIGGER advance_delivery_order AFTER UPDATE OF state ON deliveries
WHEN OLD.ordering_key IS NOT NULL AND OLD.ordering_blocked = 0
    AND OLD.state IN ('available', 'leased') AND NEW.state IN ('completed', 'dead_lettered')
BEGIN
    -- Eligibility starts at promotion or the original schedule, whichever
    -- comes later. Convert the terminal wall time to this target's active time.
    UPDATE deliveries SET ordering_blocked = 0,
        available_at_unix_ms = MAX(available_at_unix_ms, (
            SELECT released_ms - COALESCE((
                SELECT prior_paused_ms + (MIN(released_ms, COALESCE(resumed_at_ms, released_ms)) - started_at_ms)
                FROM delivery_pause_periods
                WHERE namespace = OLD.namespace AND target_kind = OLD.target_kind
                  AND target_name = OLD.target_name AND subscription_name IS OLD.subscription_name
                  AND started_at_ms <= released_ms
                ORDER BY started_at_ms DESC, id DESC LIMIT 1
            ), 0)
            FROM (SELECT COALESCE(NEW.completed_at_unix_ms, NEW.dead_lettered_at_unix_ms) AS released_ms)
        ))
    WHERE id = (
        SELECT id FROM deliveries
        WHERE namespace = OLD.namespace AND target_kind = OLD.target_kind
          AND target_name = OLD.target_name AND subscription_name IS OLD.subscription_name
          AND ordering_key = OLD.ordering_key AND state IN ('available', 'leased')
        ORDER BY id LIMIT 1
    );
END;
