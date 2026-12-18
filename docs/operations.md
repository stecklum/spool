# Operating SPOOL

Run one broker per persistent SQLite volume. Use `/livez` to detect a stalled HTTP process and `/readyz` to route requests only to a storage-ready broker. [Probe behavior](runtime.md#health-and-readiness)

## Operational logs

The broker logs readiness transitions, startup waiting for an access policy, graceful shutdown, and stale control socket recovery. Policy and settings changes log their revision after the database commit. Queries to operational HTTP routes that take at least one second log the route template, response status and duration. Health probes, Receive polls and denied authentication or authorization requests are excluded from these slow-request warnings.

The storage actor, AMQP listener and webhook adapter log the first operational failure for each component and reason. Further occurrences in the same 60-second window contribute to a summary. For example, `component=storage reason=sqlite_busy` points to SQLite contention and `component=webhook reason=http_5xx` points to a failing receiver. Expected lease, credential and policy rejections are counted at their applicable boundary. The structured warnings use fixed components and reasons, plus an occurrence count in each summary.

The statistics sampler logs the first failure in a series, then reports the number of failed samples when it recovers. Use Prometheus for request and delivery counts and traces for individual successful operations. Log entries added for these events contain no message bodies, authentication values or configuration documents.

## Target statistics

[`operations::monitoring`](../src/broker/operations/monitoring.rs) loads a TOML file of up to 32 distinct queue or subscription targets. Set `SPOOL_MONITORING_CONFIG` to the mounted file. In the standalone and federated profiles, the broker reads this file on every start and gives it precedence over the saved console monitoring settings. Changes take effect after restart. You can provision the listed targets after startup. The sampler reports a fresh snapshot once all targets exist and a sample succeeds. Use `targets = []` to disable statistics while keeping the deployment file authoritative.

```toml
[[targets]]
namespace = "demo"
target = "queue:jobs"

[[targets]]
namespace = "demo"
target = "subscription:orders/audit"
```

[`broker::operations`](../src/broker/operations.rs) schedules one sample at a time every 15 seconds and stores the last fully successful snapshot. [`store::statistics`](../src/broker/store/statistics.rs) opens a read-only connection and samples all targets in a single transaction with one shared time. It uses a 100 ms busy timeout and an interruptible one-second query budget. Sampling observes delivery state without running recovery.

Use OpenTelemetry target gauges to monitor configured queues and subscriptions. The [federated console](admin.md#read-the-charts) can also show scoped live and historical data. A sample is stale after 45 seconds. Treat missing data or failed sampling as unknown.

| Target field | What it measures |
| --- | --- |
| `available`, `leased`, `completed`, `deadLettered` | Counts by persisted delivery state. Dead letters removed during redrive are excluded. |
| `ready` | Immediately leasable on an active target, before TTL expiry and below the attempt limit. |
| `orderingBlocked` | Due deliveries waiting for the current head of their ordering key on this queue or subscription. Included in `available`. Exported as `state=ordering_blocked` without individual keys as labels. |
| `paused` | Whether the queue or subscription is paused. |
| `readyAfterResume` | Deliveries that would be immediately leasable if the target resumed now. Exported as `state=ready_after_resume` on the target delivery gauge. |
| `delayed` | Available at a future time, still within TTL and under the attempt limit. Includes scheduled deliveries and delayed retries. |
| `scheduled` | Waiting for the original schedule with no delivery attempt yet. |
| `retryDelayed` | Waiting for a retry under the broker's delivery policy. |
| `oldestReadyAgeMs` | Time since the oldest currently ready delivery became eligible, measured in active target time. Excludes time spent waiting for an earlier delivery with the same ordering key. Null when no delivery is ready. |
| `expiredLeases` | Persisted leased deliveries whose lease expiry passed. |
| `ttlDue` | Available or leased deliveries awaiting TTL recovery. |
| `oldestPendingAgeMs` | Age since original acceptance for the oldest available or leased message. Null when there is no pending delivery. |

A delivery can contribute to one physical count and more than one time-based view. For example, a leased delivery past both deadlines counts toward both `expiredLeases` and `ttlDue`. It matches both filters in the console, where its primary status is `ttl_due`. Use `available + leased` for the persisted backlog and track `ready` separately. Alert on pending age only while backlog is positive and the sample is fresh. For ready age, require a positive ready count and a fresh sample.

## Pause and resume from the host

Run these commands as an allowed operator of the private control socket. Use `--socket PATH` before the command when the socket is outside the default database location.

```sh
spoolctl queue status --namespace demo jobs
spoolctl queue pause --namespace demo jobs
spoolctl queue resume --namespace demo jobs

spoolctl subscription status --namespace demo --topic orders audit
spoolctl subscription pause --namespace demo --topic orders audit
spoolctl subscription resume --namespace demo --topic orders audit
```

All three commands report `paused` and `pausedSinceMs`. Wait for existing leases to settle or expire if the goal is to take a consumer offline. Pending counts can keep growing while delivery is paused, because publishers still enqueue work. Broker readiness continues to describe broker health.

## Configure retries

Use the private control socket. Read the revision first and replace the example revision numbers with those returned by your broker.

```sh
spoolctl retry-policy show --namespace demo --queue jobs
spoolctl retry-policy set --namespace demo --queue jobs --initial-delay 30s --multiplier 3 --max-delay 15m --max-attempts 6 --expected-revision 12
spoolctl retry-policy reset --namespace demo --queue jobs --expected-revision 13
spoolctl retry-policy show --namespace demo --topic orders --subscription audit
```

Replace `--queue jobs` with `--topic orders --subscription audit` to set or reset a subscription. Pass whole durations with `ms`, `s`, `m`, `h` or `d`. Check [limits and examples](messaging.md#retry-policies). A revision conflict requires reading the target again. The audit actions are `retry.set` and `retry.reset`.

The `spool.broker.deliveries.retry_delay` histogram records scheduled delays in seconds after commit, grouped by `reason` (`abandoned` or `lease_expired`) and `target_kind`. Compare it with retry and dead-letter counts. Actual time until the next receive also depends on pauses, consumer availability and expiry.

Group `spool.broker.deliveries.dead_lettered` by `reason` to distinguish explicit consumer rejection (`consumer_rejected`), exhausted retries (`max_attempts`) and expiry (`ttl_expired`). A committed explicit rejection adds one dead letter and schedules no retry.

## Telemetry and metrics

[`telemetry`](../src/telemetry.rs) owns log filtering, trace propagation and provider initialization. `SPOOL_TELEMETRY=off` keeps local structured logs. To enable OpenTelemetry, set `SPOOL_TELEMETRY=otlp` and direct `OTEL_EXPORTER_OTLP_ENDPOINT` at a reachable OTLP/gRPC backend. Inside a container, `localhost` refers to that container. Exports have a two-second timeout per signal. The binary allows three seconds per provider during shutdown. Export failures are logged separately from the broker's result.

[`broker::metrics`](../src/broker/metrics.rs) exposes counters and duration histograms under `spool.broker.*`. Gauges are registered by health, storage and operations. Names below are OTLP instrument names. A monitoring backend can translate them.

| Name suffix under `spool.broker.` | Type | Interpretation |
| --- | --- | --- |
| `messages.created`, `messages.deduplicated`, `deliveries.created` | Counter | New accepted messages, deduplicated receipts and the delivery fan-out. |
| `deliveries.received`, `deliveries.completed`, `deliveries.renewed`, `deliveries.abandoned` | Counter | Committed delivery and settlement transitions. A repeated lease contributes another receive. |
| `deliveries.retries_scheduled`, `deliveries.dead_lettered`, `deliveries.lease_lost` | Counter | Scheduled retries, terminal transitions by `reason`, and rejected lease settlements. |
| `storage.command.duration`, `storage.command.queue_wait` | Histogram in seconds | Work inside the actor and time in its queue, respectively. Queue wait excludes time acquiring a channel slot. |
| `storage.command.failures` | Counter | Technical storage failures by command and reason, including actor unavailability. |
| `storage.channel.used` | Gauge | Used slots in the 32-entry storage channel, including reserved capacity. |
| `http.requests`, `http.requests.rejected` | Counter | Requests by route and status. Rejections count 4xx and 503. |
| `http.client_rejections`, `http.server_errors` | Counter | Disjoint 4xx and 5xx totals by route and status. |
| `http.receive.outcomes` | Counter | Handled HTTP Receive responses by `outcome=empty\|delivered\|failed`. |
| `http.request.duration` | Histogram in seconds | HTTP elapsed time, including long polling. |
| `webhook.attempts`, `webhook.attempt.duration` | Counter and histogram in seconds | Outbound attempts and latency by outcome. |
| `webhook.failures` | Counter | Failed attempts by response class or technical reason. |
| `amqp.connections.current`, `amqp.connections.active` | Gauge and UpDownCounter | Current admitted connections and the existing signed connection accounting. Present when either AMQP endpoint is enabled. The totals combine AMQPS and WSS. |
| `amqp.handshakes`, `amqp.connections.refused` | Counter | Handshake outcomes and connection or handshake-slot capacity refusals. |
| `amqp.publish.outcomes` | Counter | Transfer outcomes `accepted\|rejected\|unknown`. An unknown outcome indicates the broker closed the connection because it could not confirm the commit result. |
| `ready`, `statistics.fresh` | Gauge | Broker readiness, and whether an enabled sampler has a current snapshot. |
| `target.deliveries`, `target.oldest_pending_age`, `target.oldest_ready_age` | Gauge | Fresh per-target delivery counts and ages in seconds. Each age is omitted when its corresponding set is empty. |

For [AMQP over WebSockets](amqp.md#amqp-over-secure-websockets), inspect the proxy's `/amqp` status first. Check the subprotocol on 400, the immediate proxy address and forwarded TLS signal on 403, the route and `[amqp_websockets]` configuration on 404, and shared AMQP capacity on 503. After 101, check the AMQP handshake counters. Delivery history records `amqp` for both AMQP transports.

The storage histograms and command spans identify AMQP publishes that create a receipt as `operation=publish_amqp_with_receipt` and receipt lookups as `operation=read_amqp_publish_receipt`. Other publishes use `operation=publish`.

Storage counters record transitions after commit. A crash between commit and recording can omit an event. Use persistent counts for current backlog and counters for throughput or failure rates. Metrics reset with the process and serve operational monitoring. The HTTP trace imports incoming W3C context and carries it into the storage span. Successful empty Receive polls produce no end-to-end result span. Outbound webhooks propagate their current context to the receiver.

Useful signals include sustained 429s, low readiness, a growing pending backlog, new dead letters, and sustained growth in actor queue wait. Separate long-poll latency from other API routes before interpreting HTTP tail latency.

## Inspect delivery history

Use the private control socket as the configured operator. Start with a message ID to inspect all destinations or look up a single delivery directly.

```sh
spoolctl message history --namespace demo --id 123
spoolctl delivery history --namespace demo --id 4821
```

If the message response includes a non-null `nextBefore`, pass its exact value as `--before` to the next message lookup. Keep IDs as strings when processing JSON. A delivery marked `partial` predates the upgrade. History expires with the message. These reads do not reserve messages or run recovery. See [the response fields and management permission](http-api.md#delivery-history).

## Retention

Automatic retention is **off by default**, including after an upgrade. It applies to a whole namespace across queues and topic subscriptions. Before enabling it, take a backup and use the manual preview to check which histories would disappear.

Both paths use the [same eligibility check](../src/broker/store/retention.rs). A message needs at least one delivery. Every delivery must have completed by the cutoff, at least seven full days ago. Open, scheduled, leased and dead-lettered deliveries protect the whole fan-out. A deduplication key or a matching deduplication record protects the message indefinitely. Pausing delivery leaves completed history subject to its usual retention window.

Each transaction scans at most 100 messages and deletes at most 1,000 deliveries. It removes the entire eligible fan-out together with its message. A fan-out over 1,000 is skipped and counted. A smaller fan-out that exceeds the remaining budget is reconsidered on the next page. SQLite can reuse freed pages. SPOOL does not run `VACUUM` automatically. Monitor volume usage separately because protected histories can still grow.

### Automatic cleanup

In **Retention → Automatic retention**, select **Configure** for the namespace, choose **Enabled**, enter the number of days and confirm the permanent deletion. The suggested window is 30 days. For a private control socket, the equivalent commands below enable a 30-day window.

```sh
spoolctl retention status --namespace demo
spoolctl retention enable --namespace demo --days 30
spoolctl retention status --namespace demo
```

Run `spoolctl retention disable --namespace demo` to stop future batches. Disabling waits behind any transaction already executing. It cannot undo committed deletions. The [management API](http-api.md#administration-endpoints) also supports reading and updating the policy. Policy changes and their audit records commit together.

The worker processes at most one batch per second across the broker, giving waiting namespaces a turn before continuing a scan. It skips work when at least half the storage channel is occupied. Every pass fixes the cutoff and highest message ID at its start. The cursor and deletions commit together, so a restart resumes the same pass. Enabling cleanup or changing the window starts a new pass behind already waiting namespaces. Each completed pass waits 15 minutes before becoming eligible again. The window is a minimum age, and a busy broker can retain data longer.

Read `lastScanMs` for the latest complete pass, `lastDeletionMs` for the latest removal, and `cutoffMs` for an active scan. Times are Unix milliseconds. `scanned` and `oversized` describe the current or most recent pass. `deletedMessages` and `deletedDeliveries` count automatic deletions across passes. On failure check `lastError` and `nextRunMs`. The failed page rolls back and retries with a delay from two seconds up to five minutes. If the broker cannot save the error, check the scheduler warning and storage health. A skipped tick preserves the scheduler retry delay. A successful storage check clears it.

OpenTelemetry exports `spool.broker.retention.enabled_namespaces` and the following instruments under `spool.broker.retention.` with `mode=automatic|manual|preview`. The counters are `messages.scanned`, `messages.deleted`, `deliveries.deleted`, `batches` and `failures`. The `batch.duration` histogram uses seconds. A preview contributes no deletions. Use the persisted status for namespace details.

### Manual cleanup

Open **Retention → Prune a namespace**, select a cutoff at least seven days before the broker's current time and choose **Preview**. Review eligible messages, deliveries and skipped oversized fan-outs. **Preview next page** advances the cursor with the same cutoff. **Apply prune** rechecks eligibility in the deletion transaction. If an automatic pass or another operator changes which messages would be deleted, the entire request fails with HTTP 409. Run **Preview** again and review the new counts before confirming.

The console sends the returned `previewToken` with the unchanged namespace, cutoff, cursor and scan limit when applying a page. Manual requests with `dryRun: false` require this token. A missing token returns HTTP 400. Each page needs its own preview.

## Backup and restore

Run the local Unix CLI with filesystem access to the live database and its SQLite sidecars. The container includes `spoolctl`. Mount a private writable backup directory accessible to the container user. Neither a control socket nor the external SQLite CLI is required.

```sh
spoolctl backup create --source /var/lib/spool/spool.db --output /backups/spool-001.db
spoolctl backup verify /backups/spool-001.db
spoolctl backup verify /backups/spool-001.db --expect-schema 25
```

Use a fresh output name in a trusted directory on a local filesystem supporting hard links and directory sync. Keep other writers away from the backup and its sidecar names. Creation reads a consistent snapshot through SQLite's online backup API without issuing a source checkpoint. Producers and consumers can continue in WAL mode. The read transaction can delay WAL recycling during the copy. Budget space for a full database copy, journal overhead and continued WAL growth. A five-minute deadline covers copying in 128-page steps and validation, with one-second SQLite busy waits. Blocking filesystem calls can take longer.

Creation checks the private copy, syncs it and publishes a standalone file (mode 0600) without replacing an existing name. A failure before publication leaves the output unpublished. After a forced interruption check for private `.spool-backup-*` staging directories and remove them only after confirming no backup is running. If directory sync fails after publication, the command reports failure and the file remains. Its crash durability is uncertain. Verify it and take a fresh backup at a new path.

### What verification accepts

Use `backup verify` on a closed, regular file (no symlink) in SQLite rollback format, with both header format bytes set to 1 and no adjacent `-wal`, `-shm` or `-journal`. This is the format produced by `backup create`. Verification opens it read-only. It rejects a WAL header even when no sidecars exist because opening a WAL database can create sidecars.

Both commands report the schema and check SQLite integrity and foreign keys. The version must be a positive migration number known to this build. For that version, each required SPOOL object must match its type, name, owning table and SQLite-stored definition after trimming leading and trailing whitespace. This preserves constraints, trigger bodies and index predicates. Even a hand-rewritten equivalent definition may fail. Additional non-unique, non-partial indexes on named columns are allowed and retained. Extra expression indexes, unique indexes, partial indexes, tables, views and triggers are rejected. SQLite internal objects are excluded from this catalog comparison.

Use `--expect-schema` for a specific rollback target. Treat nonzero exit status as failure. These checks cannot establish authenticity or replace a restore drill.

### Older manual backups

Protect backups as secrets. They contain payloads and credential digests. Secure deployment TOML, identity-provider credentials, TLS keys and other external files separately. For older deployments the manual fallback is `sqlite3 -readonly /path/to/spool.db ".timeout 5000" ".backup /path/to/new-backup.db"` with a fresh destination in a private directory. Never copy only the live main file because committed changes may still reside in WAL.

A completed SQLite CLI `.backup` can retain a WAL header. For that case, keep the original untouched. Copy the completed, closed backup into an empty, private, writable scratch directory. If it has sidecars, preserve the entire matching set together. Never discard sidecars or edit header bytes to pass verification. Run the following on the scratch copy, where SQLite may create sidecars.

```sh
sqlite3 -readonly -bail /scratch/backup.db 'PRAGMA integrity_check;' 'PRAGMA foreign_key_check;' 'PRAGMA user_version;'
```

Expect `ok`, zero foreign-key rows and the intended schema number. These manual checks omit SPOOL catalog validation. If SQLite reports errors, stop and investigate before restoring. Use another disposable copy for the isolated restore drill.

### Restore drill

Restore into a new data directory with ownership writable by the broker user. Start a compatible broker with a different endpoint and check readiness, messages, credentials, lease recovery and application permissions. A database restore brings back the database's state at the backup point, including older key-revocation status. A restore also brings back enabled retention policies and saved cursors. They can resume as soon as the broker starts. Keep the original backup intact and reconcile retention, security changes and missing business operations before exposing the recovered instance. A rewind can also allow IDs allocated after the backup to reappear. Account for this if external inboxes or webhook receivers key on delivery IDs.

## Upgrade

Pin the image by version tag or the index digest from the release notes. Before upgrading, take a verified backup and keep a copy of the current broker configuration. Stop the old broker gracefully and start the replacement with the same volume. The broker migrates SQLite during startup. Check readiness and an authenticated publish and consume flow before directing traffic to the new instance.

An older binary rejects a newer schema. To reverse such an upgrade, stop the replacement, restore the compatible backup into an empty data directory and start the previous version against it. [Schema history](storage.md#schema-migrations)
