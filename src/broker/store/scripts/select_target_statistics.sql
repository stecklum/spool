-- Logical and physical counts can overlap. In particular a lease can expire
-- while its message is already due for TTL recovery.
SELECT
    count(*) FILTER (WHERE d.state = 'available'),
    count(*) FILTER (WHERE {ready}),
    count(*) FILTER (WHERE {delayed}),
    count(*) FILTER (WHERE d.state = 'leased'),
    count(*) FILTER (WHERE {expired_lease}),
    count(*) FILTER (WHERE d.state = 'completed'),
    count(*) FILTER (WHERE d.state = 'dead_lettered' AND {not_removed}),
    count(*) FILTER (WHERE {ttl_due}),
    count(*) FILTER (WHERE {scheduled}),
    max(({logical_now}) - d.available_at_unix_ms) FILTER (WHERE {ready}),
    count(*) FILTER (WHERE {paused}),
    min(m.accepted_at_unix_ms) FILTER (WHERE d.state IN ('available', 'leased')),
    {next_schedule},
    count(*) FILTER (WHERE {ordering_blocked})
FROM deliveries d JOIN messages m ON m.id = d.message_id
{pause_join}
WHERE ?1 >= 0 {conditions}
