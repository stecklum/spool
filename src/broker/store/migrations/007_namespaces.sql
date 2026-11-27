CREATE TABLE namespaces (
    name TEXT PRIMARY KEY NOT NULL CHECK (
        length(CAST(name AS BLOB)) BETWEEN 1 AND 64
        AND instr(name, char(0)) = 0
        AND name GLOB '[a-z]*'
        AND name NOT GLOB '*[^a-z0-9_.-]*'
        AND name NOT LIKE '%..%'
        AND substr(name, -1) <> '.'
    )
) STRICT;

INSERT INTO namespaces (name)
SELECT namespace FROM queues
UNION
SELECT namespace FROM topics
UNION
SELECT namespace FROM messages;

CREATE TRIGGER queues_require_namespace_insert
BEFORE INSERT ON queues
WHEN NOT EXISTS (
    SELECT 1
    FROM namespaces
    WHERE name = NEW.namespace
)
BEGIN
    SELECT RAISE(
        ABORT,
        'namespace does not exist'
    );
END;

CREATE TRIGGER queues_require_namespace_update
BEFORE UPDATE OF namespace ON queues
WHEN NOT EXISTS (
    SELECT 1
    FROM namespaces
    WHERE name = NEW.namespace
)
BEGIN
    SELECT RAISE(
        ABORT,
        'namespace does not exist'
    );
END;

CREATE TRIGGER topics_require_namespace_insert
BEFORE INSERT ON topics
WHEN NOT EXISTS (
    SELECT 1
    FROM namespaces
    WHERE name = NEW.namespace
)
BEGIN
    SELECT RAISE(
        ABORT,
        'namespace does not exist'
    );
END;

CREATE TRIGGER topics_require_namespace_update
BEFORE UPDATE OF namespace ON topics
WHEN NOT EXISTS (
    SELECT 1
    FROM namespaces
    WHERE name = NEW.namespace
)
BEGIN
    SELECT RAISE(
        ABORT,
        'namespace does not exist'
    );
END;

CREATE TRIGGER messages_require_namespace_insert
BEFORE INSERT ON messages
WHEN NOT EXISTS (
    SELECT 1
    FROM namespaces
    WHERE name = NEW.namespace
)
BEGIN
    SELECT RAISE(
        ABORT,
        'namespace does not exist'
    );
END;

CREATE TRIGGER messages_require_namespace_update
BEFORE UPDATE OF namespace ON messages
WHEN NOT EXISTS (
    SELECT 1
    FROM namespaces
    WHERE name = NEW.namespace
)
BEGIN
    SELECT RAISE(
        ABORT,
        'namespace does not exist'
    );
END;

CREATE TRIGGER namespaces_no_delete
BEFORE DELETE ON namespaces
BEGIN
    SELECT RAISE(
        ABORT,
        'namespace deletion is not supported'
    );
END;

CREATE TRIGGER namespaces_no_rename
BEFORE UPDATE OF name ON namespaces
WHEN NEW.name <> OLD.name
BEGIN
    SELECT RAISE(
        ABORT,
        'namespace rename is not supported'
    );
END;
