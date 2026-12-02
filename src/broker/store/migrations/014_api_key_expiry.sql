ALTER TABLE api_keys
ADD COLUMN expires_at_unix_ms INTEGER
CHECK (expires_at_unix_ms IS NULL OR expires_at_unix_ms > created_at_unix_ms);
