-- One revision per destination, including targets using the defaults.
-- Replacement allocates a fresh revision even after a reset or recreation.
CREATE TABLE retry_policies (
    revision INTEGER PRIMARY KEY AUTOINCREMENT,
    namespace TEXT NOT NULL,
    target_kind TEXT NOT NULL,
    target_name TEXT NOT NULL,
    subscription_name TEXT,
    queue_name TEXT GENERATED ALWAYS AS (
        CASE WHEN target_kind = 'queue' THEN target_name END
    ) VIRTUAL,
    custom INTEGER NOT NULL DEFAULT 0 CHECK (custom IN (0,1)),
    initial_delay_ms INTEGER NOT NULL DEFAULT 1000 CHECK (initial_delay_ms BETWEEN 1000 AND 86400000),
    multiplier_tenths INTEGER NOT NULL DEFAULT 20 CHECK (multiplier_tenths BETWEEN 10 AND 100),
    max_delay_ms INTEGER NOT NULL DEFAULT 8000 CHECK (max_delay_ms BETWEEN initial_delay_ms AND 86400000),
    max_attempts INTEGER NOT NULL DEFAULT 5 CHECK (max_attempts BETWEEN 1 AND 10),
    updated_at_ms INTEGER,
    CHECK ((target_kind = 'queue' AND subscription_name IS NULL)
        OR (target_kind = 'topic' AND subscription_name IS NOT NULL)),
    FOREIGN KEY (namespace, queue_name) REFERENCES queues(namespace, name) ON DELETE CASCADE,
    FOREIGN KEY (namespace, target_name, subscription_name)
        REFERENCES subscriptions(namespace, topic_name, name) ON DELETE CASCADE
) STRICT;
CREATE UNIQUE INDEX retry_policy_target
ON retry_policies(namespace, target_kind, target_name, coalesce(subscription_name,''));
CREATE INDEX retry_policy_queue ON retry_policies(namespace, queue_name);
CREATE INDEX retry_policy_subscription ON retry_policies(namespace, target_name, subscription_name);

INSERT INTO retry_policies(namespace, target_kind, target_name)
SELECT namespace, 'queue', name FROM queues;
INSERT INTO retry_policies(namespace, target_kind, target_name, subscription_name)
SELECT namespace, 'topic', topic_name, name FROM subscriptions;

CREATE TRIGGER initialize_queue_retries AFTER INSERT ON queues
BEGIN
    INSERT INTO retry_policies(namespace, target_kind, target_name)
    VALUES (NEW.namespace, 'queue', NEW.name);
END;
CREATE TRIGGER initialize_subscription_retries AFTER INSERT ON subscriptions
BEGIN
    INSERT INTO retry_policies(namespace, target_kind, target_name, subscription_name)
    VALUES (NEW.namespace, 'topic', NEW.topic_name, NEW.name);
END;

-- Existing deliveries keep the previous 1s, 2s, 4s, 8s schedule.
ALTER TABLE deliveries ADD COLUMN retry_initial_delay_ms INTEGER NOT NULL DEFAULT 1000
    CHECK (retry_initial_delay_ms BETWEEN 1000 AND 86400000);
ALTER TABLE deliveries ADD COLUMN retry_multiplier_tenths INTEGER NOT NULL DEFAULT 20
    CHECK (retry_multiplier_tenths BETWEEN 10 AND 100);
ALTER TABLE deliveries ADD COLUMN retry_max_delay_ms INTEGER NOT NULL DEFAULT 8000
    CHECK (retry_max_delay_ms BETWEEN retry_initial_delay_ms AND 86400000);
ALTER TABLE deliveries ADD COLUMN retry_max_attempts INTEGER NOT NULL DEFAULT 5
    CHECK (retry_max_attempts BETWEEN 1 AND 10);
DROP INDEX deliveries_exhausted;
CREATE INDEX deliveries_exhausted
ON deliveries(namespace, target_kind, target_name, subscription_name)
WHERE state='available' AND attempt_count >= retry_max_attempts;

-- Widen the attempt constraint without losing pre-upgrade leases or their release counts.
DROP TRIGGER finish_delivery_attempt;
ALTER TABLE delivery_attempts RENAME TO previous_attempts;
CREATE TABLE delivery_attempts (
    delivery_id INTEGER NOT NULL REFERENCES deliveries(id) ON DELETE CASCADE,
    -- Leases from before migration 006 can exceed the current retry limit.
    -- Only migrated reservations have no recorded start time.
    attempt INTEGER NOT NULL CHECK (attempt > 0 AND (attempt <= 10 OR started_at_ms IS NULL)),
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

INSERT INTO delivery_attempts SELECT * FROM previous_attempts;
DROP TABLE previous_attempts;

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
