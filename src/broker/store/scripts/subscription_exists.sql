SELECT EXISTS (
    SELECT 1 FROM subscriptions WHERE namespace = ?1 AND topic_name = ?2 AND name = ?3
);
