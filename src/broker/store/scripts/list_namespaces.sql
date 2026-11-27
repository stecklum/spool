SELECT name
FROM namespaces
WHERE name > ?1
ORDER BY name ASC
LIMIT ?2;
