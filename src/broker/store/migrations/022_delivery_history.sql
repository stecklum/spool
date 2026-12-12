-- A release returns the attempt number to the pool. Reusing the row keeps
-- repeated releases and renewals bounded by the broker's retry limit.
CREATE TABLE delivery_attempts (
    delivery_id INTEGER NOT NULL REFERENCES deliveries(id) ON DELETE CASCADE,
    -- Leases from before migration 006 can exceed the current retry limit.
    -- Only migrated reservations have no recorded start time.
    attempt INTEGER NOT NULL CHECK (attempt > 0 AND (attempt <= 5 OR started_at_ms IS NULL)),
    started_at_ms INTEGER,
    application TEXT,
    transport TEXT CHECK (transport IN ('http','amqp','webhook')),
    lease_expires_at_ms INTEGER NOT NULL,
    renewals INTEGER NOT NULL DEFAULT 0,
    releases INTEGER NOT NULL DEFAULT 0,
    last_release_ms INTEGER,
    finished_at_ms INTEGER,
    outcome TEXT NOT NULL CHECK (outcome IN ('leased','released','completed','retry','dead_lettered')),
    failure TEXT CHECK (failure IN ('abandoned','lease_expired','ttl_expired')),
    retry_delay_ms INTEGER,
    PRIMARY KEY (delivery_id, attempt)
) STRICT, WITHOUT ROWID;

-- An earlier AMQP release can leave attempt_count at zero. Remember the
-- upgrade boundary even for these deliveries. IDs are AUTOINCREMENT.
CREATE TABLE delivery_history_boundary (last_id INTEGER NOT NULL) STRICT;
INSERT INTO delivery_history_boundary SELECT coalesce(max(id),0) FROM deliveries;

-- Preserve only known facts about in-flight leases.
INSERT INTO delivery_attempts(delivery_id, attempt, application, lease_expires_at_ms, outcome)
SELECT id, attempt_count, lease_owner_application, lease_expires_at_unix_ms, 'leased'
FROM deliveries WHERE state='leased';

-- Covers both individual and batch acknowledgements, and bulk TTL recovery.
-- Expiry between attempts never rewrites an earlier retry or creates an attempt.
CREATE TRIGGER finish_delivery_attempt AFTER UPDATE OF state ON deliveries
WHEN OLD.state='leased' AND (NEW.state='completed' OR NEW.dead_letter_reason='ttl_expired')
BEGIN
    -- TTL recovery can run long after the lease deadline. Keep detection
    -- time on the delivery and the end of the lease on the attempt.
    UPDATE delivery_attempts
       SET outcome=NEW.state, finished_at_ms=coalesce(NEW.completed_at_unix_ms, OLD.lease_expires_at_unix_ms),
           failure=NEW.dead_letter_reason
     WHERE delivery_id=OLD.id AND attempt=OLD.attempt_count;
END;

CREATE INDEX admin_redrives_by_copy ON admin_redrives(delivery_id);
