CREATE TABLE admin_roles (
    issuer TEXT NOT NULL,
    subject TEXT NOT NULL,
    role TEXT NOT NULL CHECK (role IN ('viewer', 'operator', 'admin')),
    PRIMARY KEY (issuer, subject)
) STRICT;

CREATE TABLE admin_config (
    revision INTEGER PRIMARY KEY,
    document TEXT NOT NULL,
    saved_at_ms INTEGER NOT NULL,
    actor TEXT NOT NULL
) STRICT;

CREATE TABLE admin_audit (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    time_ms INTEGER NOT NULL,
    actor TEXT NOT NULL,
    action TEXT NOT NULL,
    target TEXT NOT NULL
) STRICT;

CREATE TABLE admin_redrives (
    source_delivery INTEGER PRIMARY KEY REFERENCES deliveries(id) ON DELETE RESTRICT,
    message_id INTEGER NOT NULL,
    delivery_id INTEGER NOT NULL
) STRICT;

CREATE INDEX admin_deliveries_target
ON deliveries(namespace, target_kind, target_name, id, subscription_name);

DROP TRIGGER namespaces_no_delete;
CREATE TRIGGER namespaces_block_referenced_delete
BEFORE DELETE ON namespaces
WHEN EXISTS (SELECT 1 FROM queues WHERE namespace = OLD.name)
  OR EXISTS (SELECT 1 FROM topics WHERE namespace = OLD.name)
  OR EXISTS (SELECT 1 FROM messages WHERE namespace = OLD.name)
  OR EXISTS (SELECT 1 FROM api_keys WHERE namespace = OLD.name)
BEGIN
    SELECT RAISE(ABORT, 'namespace is still referenced');
END;
