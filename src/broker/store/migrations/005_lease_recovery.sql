CREATE INDEX deliveries_expired_queue
ON deliveries (namespace, target_name, lease_expires_at_unix_ms)
WHERE state = 'leased' AND target_kind = 'queue';

CREATE INDEX deliveries_expired_subscription
ON deliveries (namespace, target_name, subscription_name, lease_expires_at_unix_ms)
WHERE state = 'leased' AND target_kind = 'topic';
