CREATE TABLE local_installation (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    password_hash TEXT,
    generation INTEGER NOT NULL DEFAULT 0 CHECK (generation >= 0),
    CHECK ((password_hash IS NULL AND generation = 0) OR (password_hash IS NOT NULL AND generation > 0))
) STRICT;
