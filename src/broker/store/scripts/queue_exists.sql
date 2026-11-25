SELECT EXISTS (
    SELECT 1 FROM queues WHERE namespace = ?1 AND name = ?2
);
