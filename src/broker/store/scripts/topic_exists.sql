SELECT EXISTS (
    SELECT 1 FROM topics WHERE namespace = ?1 AND name = ?2
);
