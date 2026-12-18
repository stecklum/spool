UPDATE deliveries
SET state = 'completed', lease_token = NULL, lease_expires_at_unix_ms = NULL, completed_at_unix_ms = ?1,
    lease_owner_application = NULL
WHERE namespace = ?2
  AND id = ?3
  AND state = 'leased'
  AND lease_token = ?4
  AND lease_expires_at_unix_ms > ?1
RETURNING ordering_key, target_kind, target_name, subscription_name;
