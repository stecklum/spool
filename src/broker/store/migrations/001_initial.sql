CREATE TABLE messages (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT
                            CHECK (id > 0),

    namespace           TEXT NOT NULL,

    target_kind         TEXT NOT NULL
                            CHECK (target_kind IN ('queue', 'topic')),

    target_name         TEXT NOT NULL,
    subject             TEXT NOT NULL,
    content_type        TEXT NOT NULL,

    payload             BLOB NOT NULL
                            CHECK (length(payload) <= 262144),

    headers_json        TEXT NOT NULL,
    correlation_id      TEXT,
    deduplication_key   TEXT,

    accepted_at_unix_ms INTEGER NOT NULL
                            CHECK (accepted_at_unix_ms >= 0)
) STRICT;
