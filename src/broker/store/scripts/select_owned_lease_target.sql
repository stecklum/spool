SELECT target_kind, target_name, subscription_name
FROM deliveries
WHERE namespace = ?1 AND id = ?2
  AND state = 'leased' AND lease_token = ?3
  AND lease_expires_at_unix_ms > ?4
  AND lease_owner_application = ?5;
