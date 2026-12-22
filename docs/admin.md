# Broker console

Open `/admin/` to see broker readiness, live throughput, latency, storage pressure and recent diagnostics. Browse published topic messages and their actual fan-out, or inspect a queue or subscription by delivery state. The console ships in the broker container.

Use the **Theme** selector on the sign-in screen or in the console header to choose **Light** or **Dark**. The default, **System**, follows your device as its appearance changes. The console remembers your choice in this browser for this management origin and shares it across tabs. If browser storage is blocked, the choice lasts until you reload the tab.

## Set up operator access

For a fresh local Docker installation, set the `admin` password with the one-time setup code. Open the console at `http://127.0.0.1:3001/admin/`. By default, after five minutes, the next key issuance, revocation, configuration apply or restore prompts you to **Confirm admin password** in the dialog. Confirm the password, then submit the change again. [Local setup and password reset](quickstart.md#2-open-the-console)

For a network deployment, configure the [federated profile](auth-profiles.md#federated-setup) to serve the console at a separate HTTPS management origin. Register the OIDC callback for that origin and mount the client secret read-only. Add the first administrator as a broker-scoped grant in the policy manifest and apply it with `spoolctl` over the private control socket.

Forward `/admin/` to the management listener through your HTTPS reverse proxy. Preserve the request origin and disable proxy buffering for `/admin/api/v1/telemetry/live` so samples can stream to the browser. Restrict the management origin to operator and automation networks.

To exercise the console, sign in at the management origin, publish a job with the [HTTP example](http-api.md#example-queue-lifecycle), and select it from the queue. Opening a message leaves deliveries and their leases untouched.

For a native development build, run `npm --prefix web ci` and `npm --prefix web run build` from the repository root, then start `cargo run --locked` with the federated deployment settings. The native broker looks for built assets in `web/dist`. The container bundles them.

## Roles and responsibilities

| Role | Access |
| --- | --- |
| Viewer | Resource inventory, message metadata, fan-out and charts within the granted scope. |
| Operator | Viewer access plus audited payload viewing and download, dead-letter redrive and retention policy inspection and previews. |
| Admin | Operator access plus resource management, subscription filters, application keys where enabled, and manual and automatic retention within the granted scope. |

Assign a role to an exact OIDC issuer and subject at broker or namespace scope. Broker-wide readiness, telemetry and diagnostics require a broker-scoped role. Global configuration, console role visibility and audit history require a broker-scoped admin. Manage role assignments through the local policy. Browser sessions use HttpOnly and SameSite cookies and add the Secure flag on HTTPS origins. Mutations validate the browser origin and a session-bound CSRF token. Sessions use the configured idle and absolute timeouts and end on restart or after a policy change. When issuing or revoking an API key or applying or restoring configuration, the console asks for confirmation only if the broker needs [fresh authentication](auth-profiles.md#console-confirmation). Choose **Sign in again for security changes** in that dialog. Use the same account in the new tab, then return to the original tab and submit your draft again. The console never resubmits the change automatically. To rely on a valid Admin session without the second prompt, see [console confirmation modes](auth-profiles.md#console-confirmation).

## Work with resources and deliveries

- The resource catalogs show sampled pending and visible dead-letter counts. **Queues** list persisted deliveries. **Topics** list published messages and their persisted fan-out. **Subscriptions** list deliveries for that subscription. Filter by state, subject prefix, ID or acceptance time. The first page can refresh automatically.
- The broker distinguishes stored delivery state from time-based views such as ready, delayed, expired lease or TTL due. Pending includes everything stored as available or leased. The delivery drawer shows the retry availability, lease end or terminal timestamp when present. Inspection uses read-only SQL and does not trigger recovery. Lease tokens stay out of responses. Payloads are displayed as text or downloaded as bytes.
- Queue and subscription details show the scheduled delivery count, the next scheduled time and delayed retries separately. **View scheduled** opens the resource list ordered by the earliest scheduled time. Topics show the original schedule alongside the publish time and can filter to messages with at least one still-scheduled delivery.
- On a queue or subscription, **Blocked by ordering key** counts due deliveries waiting for an earlier message with the same key on that target. Select **View blocked** to filter the list (`state=ordering_blocked` on `/admin/api/v1/messages`). On a topic, the **Delivery state** filter matches publications with at least one blocked subscription delivery. Open a message to see its **Ordering key** and each delivery's state. A follower stays under **Scheduled** until its own schedule is due. Once the earlier delivery completes or moves to dead letters, the next eligible delivery starts accumulating ready time.
- A message's details show its acceptance time, original schedule and effective expiry. The next retry time belongs to the individual delivery. Scheduled statuses and counters use broker time and update with the live samples or message-list refresh. Times display in the browser's local time zone.
- Editing a subscription filter affects future publications. A resource must be empty and unreferenced before deletion. Access shows key status checked against the broker clock and application policy. The issuance dialog shows the configured lifetime and the new key's expiration. API-key secrets are returned once when issued. Revocation retains the key record and its audit history.
- In **Dead letters**, select individual rows or all dead letters on a page. You can accumulate up to 100 selections across pages, then choose **Redrive selected**. Each new copy gets a fresh delivery and attempt budget at its original queue or exact subscription, with the original payload and TTL duration.
- **Redrive and keep** leaves the originals in the delivery lists. **Redrive and remove** sends the copies and removes the originals from their queue or subscription, the dead-letter list, and current dead-letter counts in the same transaction. The audit log and message history record the removal. Repeating the operation returns the existing copy. Choosing **Redrive and remove** later can remove a previously kept original without sending another copy.
- The dead-letter list shows the most recent failures first. Its date filters use the time the delivery was dead-lettered. Each entry links to its redrive copy when present. Redrive receipts identify each source and copy, including originals removed from the list. Search the audit log by actor, action or target.
- **Retention** shows authorized namespaces, scan progress, last deletion, skipped oversized fan-outs and retry details. The list refreshes every 15 seconds. Operators can preview a manual page. Admins can apply the preview or configure [automatic retention](operations.md#retention). If the set of messages to delete changes, the console discards the preview and asks for a new one. Enabling cleanup or shortening a window requires confirmation. If the policy changed while you were editing, reopen it to review the latest revision.

## Retry policies

Open **Queues** or **Subscriptions** and choose **Inspect**. The retry policy shows the settings for new deliveries. Expand **Schedule for new deliveries** to see each wait. A topic has independent policies on its subscriptions.

Namespace admins can select **Edit retry policy**, change the delays, multiplier and attempt limit, and check the preview before saving. Choose **Restore defaults** and confirm to return to five attempts. If another admin saved a change, close the dialog and review the refreshed settings before editing again.

The attempt column shows attempts used and the limit for that delivery. In **History**, compare **Policy at creation** with the current settings to explain why an older message follows a different schedule. Partial histories show the effective policy after upgrade. A historical attempt count can exceed that limit. [Retry rules](messaging.md#retry-policies)

## Delivery history

Open a message in a queue, topic, subscription or dead-letter list. In **Delivery details**, choose **History** under the delivery ID. Each subscription has its own timeline. The newest attempt appears first. Active histories refresh every five seconds while visible. Use **Refresh** to retry a failed read.

**Consumer rejected** means the worker deliberately ended this delivery early. The attempt shows **Explicitly rejected by consumer**, the application, transport and settlement time. Check the worker's validation rules before redriving. The broker records the fixed code `consumer_rejected` without storing exception text.

A retry tells you whether a consumer returned the delivery or its lease expired. The displayed delay is the planned active wait. Pausing a target freezes the retry timer. A lease keeps its wall-clock deadline, and an expired lease can await recovery. When the broker discovers expiry later, the lease end and the time it recorded the dead letter are shown separately. A TTL can expire before the first reservation, leaving no attempts. A redrive starts a new history and links the original and copy while both exist. Following a link opens the exact delivery, even if its subscription is on another page.

AMQP releases return the attempt number for reuse. The timeline shows the latest reservation's application, transport and timestamps, together with the total renewals, release count and latest release time for that attempt. A partial history means the delivery predates history recording. Missing details cannot be reconstructed.

Viewers can inspect history within their namespaces. No payload, headers, lease tokens, credentials or application error text are included. The history lives with the delivery in the broker database, independently of telemetry collection.

## Pause or resume delivery

Open a queue or subscription and use **Pause delivery** or **Resume delivery**. The inventory and detail view show whether each target is active. The detail view shows when a pause started, the number of deliveries ready after resume and the number stored as leased.

Scheduled and retry waits show how long the delivery will wait after resume. The **Scheduled** filter on a topic keeps a message visible while any subscription is still waiting for its initial schedule, even after the original time has passed. Open the message to see each delivery's remaining TTL. The initial schedule wait does not count toward TTL.

**Available since** marks the start of the current uninterrupted period of availability. For work already ready when paused, this is the resume time. **Oldest ready** counts active waiting time across pauses.

Anyone with Viewer access to the namespace can read delivery state. Changes require an Admin grant for the namespace or broker. The audit log records `delivery.pause` and `delivery.resume` with the actor and target. Repeating an already applied change leaves the audit log and pause start unchanged.

The browser API is available at `GET /admin/api/v1/resources/delivery-state` and `PUT /admin/api/v1/resources/delivery-state`. For a queue, use `?kind=queue&namespace=demo&name=jobs`. For a subscription, use `?kind=subscription&namespace=demo&name=audit&topic=orders`. A PUT requires the console session, its CSRF token and the configured origin. Send `{"paused":true}` to pause or `{"paused":false}` to resume. The response includes `paused` and `pausedSinceMs`, which is null while active.

## Apply and restore configuration

SPOOL imports its initial webhook binding on first startup and stores configuration revisions in the broker database. Manage webhook settings, monitoring and telemetry history in the console. Statistics monitoring shows the sampler state and the last successful sample. If `SPOOL_MONITORING_CONFIG` is set, the console shows the active monitoring file as read-only. The file takes precedence at every start. Manage authentication and authorization policy with `spoolctl`.

Validate changes before applying them to check syntax and resource references. Applying changes commits a new revision. Restoring one of the last 50 revisions creates another revision. Concurrent edits produce a revision conflict and can be reloaded. A changed webhook or monitoring sampler switches after the previous instance has shut down.

Configure listener addresses, volume paths, OIDC credentials, the outbound allowlist and OTLP export at deployment time. Restart the broker to apply deployment changes. Back up the primary SQLite database to retain grants, configuration revisions, audit events and redrive markers.

## Read the charts

The browser streams samples over server-sent events. The live badge indicates stream connectivity. Metric cards also show when the underlying sample was taken. Global signals are collected on a five-second interval. API throughput and latency exclude Receive long polls and health probes, which have separate series. Receive request latency includes time waiting for a delivery.

**Operational signals** shows the latest HTTP 4xx/5xx rates, Receive outcomes, admitted AMQP connections, AMQP capacity and handshake failures, storage queue wait, and webhook failures. Select a component's **Diagnostics** link to open the corresponding logs for the current chart time range. Use **Traffic and storage diagnostics** to compare trends for those signals and look up additional metrics, including AMQP publish outcomes. The health banner shows the readiness reason when available.

The opened resource is sampled from SQLite without using the StorageActor. Configure up to 32 targets under **Telemetry history** for historical resource charts. Use references such as `demo queue:jobs`, `demo topic:events` or `demo subscription:events/notifications`, one per line. Historical target samples run every 15 seconds. Live inspection works without a target history entry. Displays leave gaps if samples are missing. Queue and subscription charts separate ready deliveries, scheduled work and delayed retries. Ready age runs from the time a delivery becomes eligible. Pending age runs from the original message acceptance.

The console retains up to 24 hours of recent metrics and diagnostics in a separate SQLite file named `<broker-db>.telemetry.sqlite`. It bounds storage and the diagnostic queue, keeps an approximate 10% trace sample by trace ID, and retains roughly 50,000 recent diagnostic rows at most. Signals are for troubleshooting. The administrative audit log lives in the primary database. If you back up the primary database alone, local chart and diagnostic history stays on the original instance.

The overview totals events across the selected chart intervals, including the current interval. Published messages and completed deliveries count different operations because a topic can create several deliveries from one publish. An incomplete interval may contain some events. The coverage indicator identifies these intervals, and the totals include only recorded samples. Earlier samples that contain rates remain available under **Traffic and storage diagnostics**, along with Receive polling, health probes and latency.

Throughput shows counter rates. Detailed charts show the highest observed value per series in each displayed interval to retain short spikes. The chart history reloads periodically and after the live connection recovers. Percentiles shown in the console are estimates derived from histogram buckets. The console works with `SPOOL_TELEMETRY=off`. Set `SPOOL_TELEMETRY=otlp` to also send signals to your own collector.

## Investigate a diagnostic event

**Diagnostics** requires a broker-scoped Viewer or higher. Choose logs or trace spans, optionally filter by component, and enter a time range in UTC. The API accepts `component`, `fromMs` and `toMs` on `GET /admin/api/v1/telemetry/diagnostics` alongside the existing `kind`, `level`, `traceId` and `before` filters. The time bounds are inclusive Unix milliseconds. Component filtering is available for events captured by this version.

Choose a trace ID from a log to look up all still-retained spans for that trace. The lookup clears the selected time range so it can include spans that began earlier. The trace-ID filter also works on logs. Open a row for structured details or export the filtered page. Local trace sampling can leave a trace ID without matching spans. Use the external backend for additional context if configured.

The page flags stalled or unavailable capture and reports diagnostic drops since broker startup. Earlier captured events can remain readable while writes are unavailable. A missing event can also result from the 24-hour or row retention limits.

## Source and verification

| Module | Responsibility |
| --- | --- |
| [Admin router](../src/broker/admin/router.rs) | Browser routes and static assets |
| [Authorization](../src/broker/admin/authorization.rs) | Broker and namespace grants for the administrative routes |
| [Audit](../src/broker/admin/audit.rs) | Administrative audit events |
| [Sessions](../src/broker/admin/session.rs) | Identity discovery, code exchange, token verification, session lifetime and MFA reauthentication |
| [Inspection](../src/broker/store/inspect.rs) | Bounded read-only SQLite access, message pages, payloads and backlog counts |
| [Application keys](../src/broker/admin/keys.rs) | Scoped key management and read-only metadata pages |
| [Configuration](../src/broker/configuration.rs) | Validation, revisions, hot application and resource reference protection |
| [Administrative storage](../src/broker/store/administration.rs) | Transactional resource changes, redrive, roles and revisions |
| [Console telemetry](../src/broker/telemetry.rs) | Signal collection, scoped sampling and history retention |
| [Live feeds](../src/broker/admin/signals.rs) | Authorized snapshots, streams and diagnostics |
| [Browser application](../web/src) | React views, message inspection, controls and ECharts time series |

Run the broker and browser integration tests with these commands.

```sh
cargo test --locked administration_
cargo build --locked
npm --prefix web ci
npm --prefix web run build
cd web
npx playwright install chromium
npm test
```

[Back to the documentation index](README.md)
