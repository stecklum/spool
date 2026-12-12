-- No row means disabled, including every namespace upgraded from an earlier release.
CREATE TABLE automatic_retention (
    namespace TEXT PRIMARY KEY NOT NULL REFERENCES namespaces(name) ON DELETE CASCADE,
    enabled INTEGER NOT NULL CHECK (enabled IN (0, 1)),
    retention_days INTEGER NOT NULL CHECK (retention_days BETWEEN 7 AND 4294967295),
    revision INTEGER NOT NULL CHECK (revision > 0),
    next_run_ms INTEGER NOT NULL DEFAULT 0,
    cutoff_ms INTEGER,
    high_id INTEGER,
    cursor_id INTEGER NOT NULL DEFAULT 0,
    scanned INTEGER NOT NULL DEFAULT 0,
    deleted_messages INTEGER NOT NULL DEFAULT 0,
    deleted_deliveries INTEGER NOT NULL DEFAULT 0,
    oversized INTEGER NOT NULL DEFAULT 0,
    last_scan_ms INTEGER,
    last_deletion_ms INTEGER,
    failures INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    CHECK ((cutoff_ms IS NULL) = (high_id IS NULL))
);

CREATE INDEX retention_due ON automatic_retention(next_run_ms, namespace) WHERE enabled = 1;

-- A message delete checks both composite child keys. With only message_id
-- indexed, SQLite can choose a target prefix and walk the whole queue per ID.
DROP INDEX deliveries_by_message;
CREATE INDEX deliveries_by_message
ON deliveries(message_id, namespace, target_kind, target_name);

DROP INDEX deduplication_by_message;
CREATE INDEX deduplication_by_message
ON publish_deduplication(message_id, namespace, target_kind, target_name);
