# Upgrade and restore

Run a single broker process per database and keep the full SQLite directory on persistent local storage. The production commands use the `spool` Compose project from the [installation guide](../README.md#installation).

## Schema compatibility

| Broker version | Latest supported schema | Startup behavior |
| --- | ---: | --- |
| `0.1.0` | 10 | Opens supported schemas up to 10 and refuses schema 11. |
| `1.0.0-rc.1` | 11 | Opens schema 11 and upgrades supported older schemas to 11. |

Migration 011 adds indexes on `messages(namespace, id)` and `publish_deduplication(message_id)` for retention. The time and disk space needed depend on the size of these tables. Rehearse on an isolated copy with space for the backup, indexes, and SQLite sidecar files.

## Upgrade procedure

1. Record the current image digest or binary version and the database schema. Securely save the matching configuration and credentials.
2. Stage the new image and keep the old image available for rollback. Pause producers and consumers. Let in-flight work settle and record operations with unknown outcomes.
3. Gracefully stop the old broker and check its exit status. Leave the database directory and sidecar files in place. Use SIGINT or the existing service's supported shutdown signal.
4. Capture the rollback point with the validated backup script after writes stop.
5. Update `SPOOL_IMAGE` in the Compose environment file and start the new broker against the original data directory.
6. Verify readiness, schema, and a small publish, receive, and complete sequence with an application key. Verify a graceful restart before resuming client traffic.

Run the backup and check schema compatibility before and after the upgrade.

```sh
db=/srv/spool/data/spool.db
sudo sqlite3 -batch -bail -readonly "$db" 'PRAGMA user_version;'
backup=$(sudo ./ops/backup.sh "$db" /srv/spool/backups)
sudo sha256sum "$backup"

# After updating the image in /srv/spool/production.env.
spool_compose() {
  docker compose --project-name spool --env-file /srv/spool/production.env -f ops/compose.production.yml "$@"
}
spool_compose config --quiet
spool_compose up -d spool
curl --fail --silent --show-error --retry-all-errors --retry 15 \
  --retry-delay 2 --retry-max-time 35 --max-time 5 https://spool.example.org/readyz
test "$(sudo sqlite3 -batch -bail -readonly "$db" 'PRAGMA user_version;')" = 11
sudo sqlite3 -batch -bail -readonly "$db" \
  "SELECT name FROM sqlite_schema WHERE type='index' AND name IN
   ('messages_by_namespace_id','deduplication_by_message') ORDER BY name;"
```

The index query should return both names. Check the [release notes](RELEASE.md) for the corresponding image and package version.

## Rollback and restore

Use a backup compatible with the broker you intend to run. For rollback to `0.1.0`, use the schema 10 backup taken after writes stopped, the previous image, and its matching configuration. Changing `PRAGMA user_version` cannot reverse schema changes. The previous binary may require a different listener and bootstrap token configuration.

Stop the current broker and preserve its directory. Restore the backup in a new directory. Check integrity and foreign keys before opening the database with an isolated broker.

```sh
restore_dir=$(sudo mktemp -d /srv/spool/restore.XXXXXXXX)
sudo chown 10001:10001 "$restore_dir"
sudo install -m 0600 -o 10001 -g 10001 "$backup" "$restore_dir/spool.db"
restore_uri="file:$restore_dir/spool.db?immutable=1"
test "$(sudo sqlite3 -batch -bail -readonly "$restore_uri" 'PRAGMA integrity_check;')" = ok
foreign_keys=$(sudo sqlite3 -batch -bail -readonly "$restore_uri" 'PRAGMA foreign_key_check;')
test -z "$foreign_keys"
sudo sqlite3 -batch -bail -readonly "$restore_uri" 'PRAGMA user_version;'
```

Use `immutable=1` only for this standalone offline copy. Start the isolated broker with its matching authorization policy and credentials, a separate listener, and outbound webhooks disabled. Verify the expected messages and deduplication receipts, active leases, and revoked and valid keys. Exercise receive and settlement with test clients.

An older backup omits later broker writes and key revocations. Reapply later revocations and reconcile producers, consumer inboxes, and external side effects before restoring traffic. IDs from a lost portion of database history can be issued again, so consumers should use stable business identifiers for idempotency.
