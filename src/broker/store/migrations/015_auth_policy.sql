CREATE TABLE auth_policy (
    revision INTEGER PRIMARY KEY CHECK (revision > 0),
    document TEXT NOT NULL CHECK (length(CAST(document AS BLOB)) BETWEEN 1 AND 131072),
    applied_at_ms INTEGER NOT NULL CHECK (applied_at_ms >= 0)
) STRICT;
