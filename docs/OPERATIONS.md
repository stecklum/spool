# Operations

## Health and readiness

`GET /livez` checks that the HTTP server is running. `GET /readyz` returns HTTP 200 after the SQLite actor completes a read check. A failed check, a success at least three seconds old, or shutdown returns HTTP 503. The health monitor checks once per second and queues at most one command. HTTP probes read the cached snapshot.

Readiness checks the actor's ability to read the `messages` table. Check database integrity and write capacity separately. The OTLP collector is independent of readiness.

## Telemetry

The default `SPOOL_TELEMETRY=otlp` exports over OTLP/gRPC to `OTEL_EXPORTER_OTLP_ENDPOINT`. Use `SPOOL_TELEMETRY=off` for local structured logs only. Each export has a two-second timeout. At shutdown, each of the three providers has a three-second budget. Telemetry failures are reported locally and the broker controls the exit status.

Storage metrics distinguish time in the command queue from synchronous processing time. `spool.broker.storage.channel.used` includes queued and reserved slots. Histogram durations are in seconds. The broker counts committed operations even if the client disconnects. Counters can reset after a restart, and a crash between commit and recording can omit an event.

Request traces cover HTTP, authentication, JWKS refresh when required, and commands on the storage thread. Webhook attempts have their own span and propagate outgoing trace context. Counter labels are bounded to operations, status codes, route templates, and reasons. Target labels come only from the monitoring configuration.

## Target statistics

This example monitors an existing queue and subscription.

```toml
[[targets]]
namespace = "demo"
target = "queue:jobs"

[[targets]]
namespace = "demo"
target = "subscription:work/audit"
```

Set `SPOOL_MONITORING_CONFIG` to the file. The broker validates at most 32 distinct targets at startup. It samples them in a read-only transaction every 15 seconds with a one-second query budget and a 100 millisecond SQLite busy timeout. The query budget cannot interrupt a blocked filesystem operation. Only complete snapshots are published.

`GET /v1/operations/statistics` requires the bootstrap token. `disabled` means no configuration, `unavailable` means no snapshot yet, and `stale` means the last snapshot is at least 45 seconds old. The API keeps the last snapshot with its original timestamp. Target gauges are emitted for fresh snapshots. Dashboards gate target queries on freshness because collectors can retain older samples.

Physical states are `available`, `leased`, `completed`, and `deadLettered`. `ready` and `delayed` are subsets of available deliveries below the attempt limit and with no overdue TTL. `expiredLeases` counts leases at or past expiration. `ttlDue` counts non-terminal deliveries with overdue TTL. `oldestPendingAgeMs` comes from the acceptance time of the oldest non-terminal message and is `null` when the backlog is empty. The query does not change delivery state.

## Retention

`POST /v1/namespaces/{namespace}/maintenance/prune` requires the bootstrap token. Each request scans up to 100 message IDs and deletes at most 1,000 deliveries. A fan-out is deleted as a unit when all its deliveries are complete, its last completion is at or before the cutoff, and the message has neither a deduplication key nor a deduplication record.

1. Choose `completedBeforeUnixMs` at least seven days in the past. Start with `afterMessageId = "0"` and `dryRun = true`.
2. Inspect the proposed deletions. Repeat with `dryRun = false` to apply the batch.
3. Continue with the `nextAfterMessageId` from the deletion response. Protected IDs count toward the scan and a full page can lead to an empty next page.
4. Check `skippedOversizedFanouts`. Fan-outs larger than the total delivery limit are retained. If a valid fan-out exceeds only the remaining budget, the next request resumes before that message.

Retention preserves active, failed, and deduplicated messages. SQLite can reuse freed pages even when the file size stays the same.

## Online backup and restore

```sh
./ops/backup.sh "$SPOOL_BROKER_DB" ./backups
```

The script uses the SQLite CLI and the Online Backup API to capture committed WAL state. It reads the source, stages the copy in a private directory, and publishes a new file only after `integrity_check` and `foreign_key_check` pass. The validated Unix backup has mode `0600`. Store compatible authorization, OAuth2 and monitoring configurations and credentials separately.

Restore into a new directory and check integrity before starting an isolated broker. Publishes and settlements made after the backup can be absent, and a key revoked after the backup can be accepted again. Reconcile key revocations and business state before restoring traffic. [Upgrade and restore procedure](UPGRADE.md)

The backup and restore integration test requires the SQLite CLI.

```sh
cargo test --release --locked broker_backup_can_be_restored_consistently -- --ignored --nocapture
```

## Prometheus and Grafana

```sh
docker compose -f ops/compose.yml up -d
```

The local Collector receives OTLP/gRPC at `127.0.0.1:4317`. Prometheus scrapes its exporter on port 9464 and is reachable locally on port 9090. The sample pipeline sends traces and logs to the Collector debug exporter.

Import the [operations dashboard](../ops/grafana/spool-operations.json) and select the Prometheus data source. The [alert rules](../ops/prometheus/spool-alerts.yml) use freshness gates for target series. `MessageTooOld` also requires a positive backlog for the same target, so a retained age sample cannot keep the alert active after a queue is drained. [Promtool rule tests](../ops/prometheus/spool-alerts.test.yml)
