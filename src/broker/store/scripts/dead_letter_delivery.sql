UPDATE deliveries
SET state = 'dead_lettered', dead_letter_reason = 'consumer_rejected', dead_lettered_at_unix_ms = ?1,
    lease_token = NULL, lease_expires_at_unix_ms = NULL, lease_owner_application = NULL
WHERE namespace = ?2
  AND id = ?3
  AND state = 'leased'
  AND lease_token = ?4
  AND lease_expires_at_unix_ms > ?1
RETURNING ordering_key, target_kind, target_name, subscription_name;
