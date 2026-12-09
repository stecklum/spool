CREATE INDEX deliveries_dead_letters_by_time
ON deliveries (dead_lettered_at_unix_ms DESC, id DESC)
WHERE state = 'dead_lettered';
