CREATE TABLE queues (
    namespace TEXT NOT NULL,
    name      TEXT NOT NULL,

    PRIMARY KEY (namespace, name)
) STRICT;

CREATE TABLE topics (
    namespace TEXT NOT NULL,
    name      TEXT NOT NULL,

    PRIMARY KEY (namespace, name)
) STRICT;

CREATE TABLE subscriptions (
    namespace  TEXT NOT NULL,
    topic_name TEXT NOT NULL,
    name       TEXT NOT NULL,

    PRIMARY KEY (namespace, topic_name, name),
    FOREIGN KEY (namespace, topic_name)
        REFERENCES topics (namespace, name) ON DELETE RESTRICT
) STRICT;

CREATE TABLE subscription_filters (
    namespace         TEXT NOT NULL,
    topic_name        TEXT NOT NULL,
    subscription_name TEXT NOT NULL,

    position INTEGER NOT NULL CHECK (position BETWEEN 0 AND 31),
    pattern  TEXT NOT NULL CHECK (length(pattern) BETWEEN 1 AND 128),

    PRIMARY KEY (namespace, topic_name, subscription_name, position),
    UNIQUE (namespace, topic_name, subscription_name, pattern),
    FOREIGN KEY (namespace, topic_name, subscription_name)
        REFERENCES subscriptions (namespace, topic_name, name) ON DELETE RESTRICT
) STRICT;
