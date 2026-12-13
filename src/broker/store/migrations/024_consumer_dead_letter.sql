-- Replace the reason constraint in place so delivery IDs, references and
-- the AUTOINCREMENT high-water mark survive. The startup transaction hides
-- the intermediate state and rolls back both tables together on failure.
DROP TRIGGER finish_delivery_attempt;
CREATE TEMP TABLE saved_dead_letters AS
SELECT id, dead_letter_reason, dead_lettered_at_unix_ms
FROM deliveries WHERE state = 'dead_lettered';

UPDATE deliveries
SET state = 'available', dead_letter_reason = NULL, dead_lettered_at_unix_ms = NULL
WHERE state = 'dead_lettered';

ALTER TABLE deliveries DROP COLUMN dead_letter_reason;
ALTER TABLE deliveries ADD COLUMN dead_letter_reason TEXT CHECK (
    (state = 'dead_lettered'
        AND dead_letter_reason IS NOT NULL
        AND dead_letter_reason IN ('max_attempts', 'ttl_expired', 'consumer_rejected')
        AND (dead_letter_reason <> 'consumer_rejected' OR attempt_count > 0)
        AND dead_lettered_at_unix_ms IS NOT NULL AND dead_lettered_at_unix_ms >= 0)
    OR (state <> 'dead_lettered'
        AND dead_letter_reason IS NULL AND dead_lettered_at_unix_ms IS NULL)
);

UPDATE deliveries
SET state = 'dead_lettered', dead_letter_reason = saved.dead_letter_reason,
    dead_lettered_at_unix_ms = saved.dead_lettered_at_unix_ms
FROM saved_dead_letters AS saved WHERE deliveries.id = saved.id;
DROP TABLE saved_dead_letters;

ALTER TABLE delivery_attempts RENAME TO previous_attempts;
CREATE TABLE delivery_attempts (
    delivery_id INTEGER NOT NULL REFERENCES deliveries(id) ON DELETE CASCADE,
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
    failure TEXT CHECK (failure IN ('abandoned','lease_expired','ttl_expired','consumer_rejected')),
    retry_delay_ms INTEGER,
    PRIMARY KEY (delivery_id, attempt)
) STRICT, WITHOUT ROWID;

INSERT INTO delivery_attempts SELECT * FROM previous_attempts;
DROP TABLE previous_attempts;

-- TTL recovery may detect expiry late. Explicit rejection ends the attempt
-- at the instant of settlement, just like completion.
CREATE TRIGGER finish_delivery_attempt AFTER UPDATE OF state ON deliveries
WHEN OLD.state = 'leased' AND (NEW.state = 'completed'
    OR NEW.dead_letter_reason IN ('ttl_expired', 'consumer_rejected'))
BEGIN
    UPDATE delivery_attempts
       SET outcome = NEW.state,
           finished_at_ms = CASE NEW.dead_letter_reason
               WHEN 'ttl_expired' THEN OLD.lease_expires_at_unix_ms
               WHEN 'consumer_rejected' THEN NEW.dead_lettered_at_unix_ms
               ELSE NEW.completed_at_unix_ms END,
           failure = NEW.dead_letter_reason
     WHERE delivery_id = OLD.id AND attempt = OLD.attempt_count;
END;
