SELECT COUNT(*)
FROM deliveries
WHERE namespace = ?1 AND message_id = ?2;
