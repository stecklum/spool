INSERT INTO subscriptions (namespace, topic_name, name)
VALUES (?1, ?2, ?3)
ON CONFLICT (namespace, topic_name, name) DO NOTHING;
