ALTER TABLE messages ADD COLUMN ttl_ms INTEGER;

ALTER TABLE messages ADD COLUMN expires_at_unix_ms INTEGER
CHECK (
    (ttl_ms IS NULL AND expires_at_unix_ms IS NULL)
    OR
    (
        ttl_ms IS NOT NULL
        AND ttl_ms BETWEEN 1000 AND 604800000
        AND expires_at_unix_ms IS NOT NULL
        AND expires_at_unix_ms > accepted_at_unix_ms
        AND expires_at_unix_ms - accepted_at_unix_ms = ttl_ms
    )
);

ALTER TABLE deliveries ADD COLUMN dead_lettered_at_unix_ms INTEGER;

ALTER TABLE deliveries ADD COLUMN dead_letter_reason TEXT
CHECK (
    (
        state = 'dead_lettered'
        AND dead_letter_reason IS NOT NULL
        AND dead_letter_reason IN ('max_attempts', 'ttl_expired')
        AND dead_lettered_at_unix_ms IS NOT NULL
        AND dead_lettered_at_unix_ms >= 0
    )
    OR
    (
        state <> 'dead_lettered'
        AND dead_letter_reason IS NULL
        AND dead_lettered_at_unix_ms IS NULL
    )
);

CREATE INDEX messages_by_expiry
ON messages (namespace, target_kind, target_name, expires_at_unix_ms, id)
WHERE expires_at_unix_ms IS NOT NULL;

CREATE INDEX deliveries_dead_letters
ON deliveries (
    namespace, target_kind, target_name, subscription_name,
    dead_lettered_at_unix_ms, id
)
WHERE state = 'dead_lettered';
