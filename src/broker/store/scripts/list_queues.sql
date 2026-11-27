SELECT name
FROM queues
WHERE namespace = ?1 AND name > ?2
ORDER BY name ASC
LIMIT ?3;
