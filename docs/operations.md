# Operating SPOOL

Run one broker per persistent SQLite volume. Use `/livez` to detect a stalled HTTP process and `/readyz` to route requests only to a storage-ready broker. [Probe behavior](runtime.md#health-and-readiness)

## Target statistics

[`operations::monitoring`](../src/broker/operations/monitoring.rs) loads a TOML file of up to 32 distinct existing queue or subscription targets. Set `SPOOL_MONITORING_CONFIG` to the mounted file.

```toml
[[targets]]
namespace = "demo"
target = "queue:jobs"

[[targets]]
namespace = "demo"
target = "subscription:orders/audit"
```

[`broker::operations`](../src/broker/operations.rs) schedules one sample at a time every 15 seconds and stores the last fully successful snapshot. [`store::statistics`](../src/broker/store/statistics.rs) opens a read-only connection and samples all targets in a single transaction with one shared time. It uses a 100 ms busy timeout and an interruptible one-second query budget. Sampling observes delivery state without running recovery.

Use the bootstrap credential with `GET /v1/operations/statistics`. The response contains `status`, `sampledAtUnixMs`, and `targets`. The status is `disabled` without configuration, `unavailable` before the first successful sample, `fresh` for a sample younger than 45 seconds, or `stale` past that age. A stale response retains the last known values. Treat missing data or failed sampling as unknown.

| Target field | What it measures |
| --- | --- |
| `available`, `leased`, `completed`, `deadLettered` | Counts by persisted delivery state. Dead letters removed during redrive are excluded. |
| `ready` | Available now, before TTL expiry and below the attempt limit. |
| `delayed` | Available after a future retry time, still within TTL and under the attempt limit. |
| `expiredLeases` | Persisted leased deliveries whose lease expiry passed. |
| `ttlDue` | Available or leased deliveries awaiting TTL recovery. |
| `oldestPendingAgeMs` | Age since original acceptance for the oldest available or leased message. Null when there is no pending delivery. |

A delivery can contribute to one physical count and more than one time-based view. Use `available + leased` for the persisted backlog and track `ready` separately. Alert on age only while backlog is positive and the sample is fresh.

## Telemetry and metrics

[`telemetry`](../src/telemetry.rs) owns log filtering, trace propagation and provider initialization. `SPOOL_TELEMETRY=off` keeps local structured logs. To enable OpenTelemetry, set `SPOOL_TELEMETRY=otlp` and direct `OTEL_EXPORTER_OTLP_ENDPOINT` at a reachable OTLP/gRPC backend. Inside a container, `localhost` refers to that container. Exports have a two-second timeout per signal. The binary allows three seconds per provider during shutdown. Export failures are logged separately from the broker's result.

[`broker::metrics`](../src/broker/metrics.rs) exposes counters and duration histograms under `spool.broker.*`. Gauges are registered by health, storage and operations. Names below are OTLP instrument names. A monitoring backend can translate them.

| Name suffix under `spool.broker.` | Type | Interpretation |
| --- | --- | --- |
| `messages.created`, `messages.deduplicated`, `deliveries.created` | Counter | New accepted messages, deduplicated receipts and the delivery fan-out. |
| `deliveries.received`, `deliveries.completed`, `deliveries.renewed`, `deliveries.abandoned` | Counter | Committed delivery and settlement transitions. A repeated lease contributes another receive. |
| `deliveries.retries_scheduled`, `deliveries.dead_lettered`, `deliveries.lease_lost` | Counter | Scheduled retries, terminal transitions by `reason`, and rejected lease settlements. |
| `storage.command.duration`, `storage.command.queue_wait` | Histogram in seconds | Work inside the actor and time in its queue, respectively. Queue wait excludes time acquiring a channel slot. |
| `storage.channel.used` | Gauge | Used slots in the 32-entry storage channel, including reserved capacity. |
| `http.requests`, `http.requests.rejected` | Counter | Requests by route and status. Rejections count 4xx and 503. |
| `http.request.duration` | Histogram in seconds | HTTP elapsed time, including long polling. |
| `webhook.attempts`, `webhook.attempt.duration` | Counter and histogram in seconds | Outbound attempts and latency by outcome. |
| `ready`, `statistics.fresh` | Gauge | Broker readiness, and whether an enabled sampler has a current snapshot. |
| `target.deliveries`, `target.oldest_pending_age` | Gauge | Fresh per-target delivery counts and age in seconds. Age is omitted for an empty target. |

Storage counters record transitions after commit. A crash between commit and recording can omit an event. Use persistent counts for current backlog and counters for throughput or failure rates. Metrics reset with the process and serve operational monitoring. The HTTP trace imports incoming W3C context and carries it into the storage span. Outbound webhooks propagate their current context to the receiver.

Useful signals include sustained 429s, low readiness, a growing pending backlog, new dead letters, and sustained growth in actor queue wait. Separate long-poll latency from other API routes before interpreting HTTP tail latency.

## Retention

[`store::retention`](../src/broker/store/retention.rs) implements manual pruning. With the bootstrap credential, use `POST /v1/namespaces/{namespace}/maintenance/prune` to inspect or remove eligible completed message histories. Start with `dryRun: true`.

```json
{
  "completedBeforeUnixMs": 1700000000000,
  "afterMessageId": "0",
  "scanLimit": 100,
  "dryRun": true
}
```

Replace the example timestamp with the desired cutoff at least seven days before the broker's current time. An eligible message has at least one delivery, and all its deliveries completed by the cutoff. The operation retains active deliveries, dead letters, messages with a deduplication key and messages referenced by a deduplication record.

Each call scans up to 100 message IDs and can remove at most 1,000 deliveries. It removes the complete eligible fan-out and its message in the same transaction. Oversized fan-outs are skipped and counted. If a valid fan-out would exceed the remaining budget, the next page can resume before that message. Use `nextAfterMessageId` for the next request, with the same cutoff, until the cursor is null.

The response reports `dryRun`, `scannedMessages`, `eligibleMessages`, `eligibleDeliveries`, `deletedMessages`, `deletedDeliveries`, `skippedOversizedFanouts` and `nextAfterMessageId`. A dry run executes the selection without deleting rows. Run a fresh pass with `dryRun: false` once the selected namespace and cutoff are correct. Pruned space can be reused by SQLite.

## Backup and restore

Use SQLite's online backup API to take a live, consistent copy. For example, with the SQLite CLI use `sqlite3 -readonly /path/to/spool.db ".timeout 5000" ".backup /path/to/new-backup.db"` with a fresh destination in a private directory. Use paths appropriate to your volume mount. Committed changes can still reside in the live WAL, so use the backup API for live copies.

Run `PRAGMA integrity_check;` and `PRAGMA foreign_key_check;` against the backup. Expect `ok` and zero result rows respectively. Keep the bootstrap token, operator TOML and TLS settings securely alongside your recovery procedure. Database backups contain payloads and credential digests.

Restore into a new data directory with ownership writable by the broker user. Start a compatible broker with a different endpoint and check readiness, messages, credentials, lease recovery and application permissions. A database restore brings back the database's state at the backup point, including older key-revocation status. Reconcile security changes and missing business operations before exposing the recovered instance. A rewind can also allow IDs allocated after the backup to reappear. Account for this if external inboxes or webhook receivers key on delivery IDs.

## Upgrade

Pin the image by version tag or the index digest from the release notes. Before upgrading, take a verified backup and keep a copy of the current broker configuration. Stop the old broker gracefully and start the replacement with the same volume. The broker migrates SQLite during startup. Check readiness and an authenticated publish and consume flow before directing traffic to the new instance.

An older binary rejects a newer schema. To reverse such an upgrade, stop the replacement, restore the compatible backup into an empty data directory and start the previous version against it. [Schema history](storage.md#schema-migrations)
