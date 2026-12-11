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
| `paused` | Whether the queue or subscription is paused. |
| `readyAfterResume` | Deliveries that would be immediately leasable if the target resumed now. Exported as `state=ready_after_resume` on the target delivery gauge. |
| `delayed` | Available at a future time, still within TTL and under the attempt limit. Includes scheduled deliveries and delayed retries. |
| `scheduled` | Waiting for the original schedule with no delivery attempt yet. |
| `retryDelayed` | Waiting for a retry under the broker's delivery policy. |
| `oldestReadyAgeMs` | Time since the oldest currently ready delivery became eligible, measured in active target time. Null when no delivery is ready. |
| `expiredLeases` | Persisted leased deliveries whose lease expiry passed. |
| `ttlDue` | Available or leased deliveries awaiting TTL recovery. |
| `oldestPendingAgeMs` | Age since original acceptance for the oldest available or leased message. Null when there is no pending delivery. |

A delivery can contribute to one physical count and more than one time-based view. Use `available + leased` for the persisted backlog and track `ready` separately. Alert on pending age only while backlog is positive and the sample is fresh. For ready age, require a positive ready count and a fresh sample.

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
| `amqp.connections.current`, `amqp.connections.active` | Gauge and UpDownCounter | Current admitted connections and the existing signed connection accounting. Present when the AMQP listener is enabled. |
| `amqp.handshakes`, `amqp.connections.refused` | Counter | Handshake outcomes and connection or handshake-slot capacity refusals. |
| `amqp.publish.outcomes` | Counter | Transfer outcomes `accepted\|rejected\|unknown`. An unknown outcome indicates the broker closed the connection because it could not confirm the commit result. |
| `ready`, `statistics.fresh` | Gauge | Broker readiness, and whether an enabled sampler has a current snapshot. |
| `target.deliveries`, `target.oldest_pending_age`, `target.oldest_ready_age` | Gauge | Fresh per-target delivery counts and ages in seconds. Each age is omitted when its corresponding set is empty. |

The storage histograms and command spans identify AMQP publishes that create a receipt as `operation=publish_amqp_with_receipt` and receipt lookups as `operation=read_amqp_publish_receipt`. Other publishes use `operation=publish`.

Storage counters record transitions after commit. A crash between commit and recording can omit an event. Use persistent counts for current backlog and counters for throughput or failure rates. Metrics reset with the process and serve operational monitoring. The HTTP trace imports incoming W3C context and carries it into the storage span. Successful empty Receive polls produce no end-to-end result span. Outbound webhooks propagate their current context to the receiver.

Useful signals include sustained 429s, low readiness, a growing pending backlog, new dead letters, and sustained growth in actor queue wait. Separate long-poll latency from other API routes before interpreting HTTP tail latency.

## Retention

[`store::retention`](../src/broker/store/retention.rs) implements manual pruning. In the federated console, open **Retention** to inspect or remove eligible completed message histories. Start with **Preview**.

Select the namespace and a cutoff at least seven days before the broker's current time. An eligible message has at least one delivery, and all its deliveries completed by the cutoff. The operation retains active deliveries, dead letters, messages with a deduplication key and messages referenced by a deduplication record.

Each operation scans up to 100 message IDs and can remove at most 1,000 deliveries. It removes the complete eligible fan-out and its message in the same transaction. Oversized fan-outs are skipped and counted. If a valid fan-out would exceed the remaining budget, the next page can resume before that message. Use **Preview next page** to continue with the same cutoff.

The preview shows scanned messages, eligible messages and deliveries, and skipped oversized fan-outs. Review the counts and select **Apply prune** to delete eligible entries. The broker checks eligibility again and reports the number of deleted messages and deliveries. SQLite can reuse the freed space.

## Backup and restore

Use SQLite's online backup API to take a live, consistent copy. For example, with the SQLite CLI use `sqlite3 -readonly /path/to/spool.db ".timeout 5000" ".backup /path/to/new-backup.db"` with a fresh destination in a private directory. Use paths appropriate to your volume mount. Committed changes can still reside in the live WAL, so use the backup API for live copies.

Run `PRAGMA integrity_check;` and `PRAGMA foreign_key_check;` against the backup. Expect `ok` and zero result rows respectively. Keep the deployment TOML, identity-provider credentials and TLS settings securely alongside your recovery procedure. Database backups contain payloads and credential digests.

Restore into a new data directory with ownership writable by the broker user. Start a compatible broker with a different endpoint and check readiness, messages, credentials, lease recovery and application permissions. A database restore brings back the database's state at the backup point, including older key-revocation status. Reconcile security changes and missing business operations before exposing the recovered instance. A rewind can also allow IDs allocated after the backup to reappear. Account for this if external inboxes or webhook receivers key on delivery IDs.

## Upgrade

Pin the image by version tag or the index digest from the release notes. Before upgrading, take a verified backup and keep a copy of the current broker configuration. Stop the old broker gracefully and start the replacement with the same volume. The broker migrates SQLite during startup. Check readiness and an authenticated publish and consume flow before directing traffic to the new instance.

An older binary rejects a newer schema. To reverse such an upgrade, stop the replacement, restore the compatible backup into an empty data directory and start the previous version against it. [Schema history](storage.md#schema-migrations)
