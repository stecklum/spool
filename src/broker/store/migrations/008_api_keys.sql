CREATE TABLE api_keys (
    id TEXT PRIMARY KEY NOT NULL CHECK (
        length(CAST(id AS BLOB)) = 22
        AND instr(id, char(0)) = 0
        AND id NOT GLOB '*[^A-Za-z0-9_-]*'
        AND substr(id, -1) IN ('A', 'Q', 'g', 'w')
    ),
    namespace TEXT NOT NULL,
    application TEXT NOT NULL CHECK (
        length(CAST(application AS BLOB)) BETWEEN 1 AND 64
        AND instr(application, char(0)) = 0
        AND application GLOB '[a-z]*'
        AND application NOT GLOB '*[^a-z0-9_.-]*'
        AND application NOT LIKE '%..%'
        AND substr(application, -1) <> '.'
    ),
    secret_digest BLOB NOT NULL CHECK (length(secret_digest) = 32),
    created_at_unix_ms INTEGER NOT NULL CHECK (created_at_unix_ms >= 0),
    revoked_at_unix_ms INTEGER CHECK (
        revoked_at_unix_ms IS NULL OR revoked_at_unix_ms >= created_at_unix_ms
    ),
    FOREIGN KEY (namespace) REFERENCES namespaces (name) ON DELETE RESTRICT
) STRICT;

CREATE INDEX api_keys_by_namespace ON api_keys (namespace, id);
