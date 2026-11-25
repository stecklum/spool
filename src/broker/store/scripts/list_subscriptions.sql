SELECT s.name, f.position, f.pattern
FROM subscriptions AS s
LEFT JOIN subscription_filters AS f
    ON f.namespace = s.namespace
    AND f.topic_name = s.topic_name
    AND f.subscription_name = s.name
WHERE s.namespace = ?1 AND s.topic_name = ?2
ORDER BY s.name, f.position;
