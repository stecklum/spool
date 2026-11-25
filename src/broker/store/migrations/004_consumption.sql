ALTER TABLE deliveries ADD COLUMN lease_token BLOB;
ALTER TABLE deliveries ADD COLUMN lease_expires_at_unix_ms INTEGER;

ALTER TABLE deliveries
ADD COLUMN completed_at_unix_ms INTEGER
CHECK (
    (
        state = 'leased'
        AND lease_token IS NOT NULL
        AND length(lease_token) = 16
        AND lease_expires_at_unix_ms IS NOT NULL
        AND lease_expires_at_unix_ms > available_at_unix_ms
        AND attempt_count > 0
        AND completed_at_unix_ms IS NULL
    )
    OR
    (
        state = 'completed'
        AND lease_token IS NULL
        AND lease_expires_at_unix_ms IS NULL
        AND completed_at_unix_ms IS NOT NULL
        AND completed_at_unix_ms >= 0
        AND attempt_count > 0
    )
    OR
    (
        state IN ('available', 'dead_lettered')
        AND lease_token IS NULL
        AND lease_expires_at_unix_ms IS NULL
        AND completed_at_unix_ms IS NULL
    )
);

CREATE INDEX deliveries_receive_queue
ON deliveries (namespace, target_name, available_at_unix_ms, id)
WHERE state = 'available' AND target_kind = 'queue';

CREATE INDEX deliveries_receive_subscription
ON deliveries (namespace, target_name, subscription_name, available_at_unix_ms, id)
WHERE state = 'available' AND target_kind = 'topic';
