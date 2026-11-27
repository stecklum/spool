SELECT name
FROM topics
WHERE namespace = ?1 AND name > ?2
ORDER BY name ASC
LIMIT ?3;
