# Broker console

Open `/admin/` to see broker readiness, live throughput, latency, storage pressure and recent diagnostics. Browse published topic messages and their actual fan-out, or inspect a queue or subscription by delivery state. The console ships in the broker container.

The [federated profile](auth-profiles.md#federated-setup) places the console on a separate HTTPS management origin. Assign roles in the policy manifest and apply it through the local control socket. The following console settings and recovery example apply to legacy authentication.

## Try it locally

Build the image from the repository with `docker build -t spool:local .`. Reuse the token file and data volume from [the quickstart](quickstart.md). Add these flags when starting the container.

```sh
--publish 127.0.0.1:3100:3100 \
--env SPOOL_ADMIN_ENABLED=1 \
--env SPOOL_ADMIN_RECOVERY_BIND=0.0.0.0:3100 \
--env SPOOL_ADMIN_RECOVERY_ALLOW_REMOTE_BIND=1 \
--env SPOOL_ADMIN_RECOVERY_ORIGIN=http://127.0.0.1:3100
```

Open `http://127.0.0.1:3100/admin/` and enter the bootstrap token. To try the full path, create a namespace and a queue, publish a job with the [HTTP example](http-api.md#example-queue-lifecycle), then open the queue and select the message. Opening a message leaves deliveries and their leases untouched.

For a native development build, run `npm --prefix web ci`, `npm --prefix web run build` and `cargo run --locked` from the repository root. Supply the regular broker settings plus the recovery settings above, use `127.0.0.1:3100` as the recovery bind, and omit the remote-bind setting.

## Configure sign-in for operators

In Auth0, create a **Regular Web Application**. Enable the Authorization Code grant, use RS256 ID tokens and configure the token endpoint authentication method as **POST** (`client_secret_post`). Register the full callback URL, for example `https://broker.example.com/admin/api/v1/session/callback`. The console uses OpenID Connect discovery, PKCE with S256, state and nonce. Use a user connection with appropriate access controls. The application is distinct from the M2M registrations used by broker clients. [Auth0 confidential clients and PKCE](https://support.auth0.com/center/s/article/combining-pkce-and-a-client-secret-for-auth0-applications)

```dotenv
SPOOL_ADMIN_ENABLED=1
SPOOL_ADMIN_ORIGIN=https://broker.example.com
SPOOL_ADMIN_OIDC_ISSUER=https://your-tenant.eu.auth0.com/
SPOOL_ADMIN_OIDC_CLIENT_ID=your-console-client-id
SPOOL_ADMIN_OIDC_SECRET_FILE=/run/secrets/spool_console_oidc
```

Mount the OIDC client secret as a file readable by the broker user. Use the exact issuer from the discovery document, including its trailing slash if present. SPOOL uses discovery, token and JWKS endpoints on the issuer's HTTPS origin.

To create the first administrator, enable the private recovery listener, authenticate on it, then use **Access → Assign role** with the exact OIDC subject shown by your identity provider, such as `auth0|your-user-id`. Verify public sign-in and remove the recovery environment variables when you recreate the broker. For a remote machine, use an SSH local port forward to its loopback-published recovery port. Keep that listener separate from the public reverse proxy and use a private network for the container. A native recovery bind defaults to requiring a loopback address. The explicit remote-bind setting is for environments such as container port publishing, where host loopback exposure is configured outside the broker.

The reverse proxy can be any HTTPS proxy or load balancer. Forward the `/admin/` paths to the regular broker listener, preserve the request origin, disable proxy buffering for `/admin/api/v1/telemetry/live`, and allow streaming responses. Recovery and public sessions are isolated. Sign-out ends the SPOOL session. The identity provider manages its own sign-in session.

| Setting | Purpose |
| --- | --- |
| `SPOOL_ADMIN_ENABLED` | `1` enables the console. The default is off. |
| `SPOOL_ADMIN_ORIGIN` | Browser-visible origin without a path. HTTPS is required for OIDC. |
| `SPOOL_ADMIN_OIDC_ISSUER`, `SPOOL_ADMIN_OIDC_CLIENT_ID`, `SPOOL_ADMIN_OIDC_SECRET_FILE` | Set together for public sign-in. |
| `SPOOL_ADMIN_RECOVERY_BIND`, `SPOOL_ADMIN_RECOVERY_ORIGIN` | Set together for private recovery. The browser origin must use a numeric loopback address. |
| `SPOOL_ADMIN_RECOVERY_ALLOW_REMOTE_BIND` | Explicitly allows a non-loopback recovery bind inside the container. |
| `SPOOL_ADMIN_OUTBOUND_ORIGINS` | Space-separated origins for new webhook destinations and broker OAuth2 JWKS endpoints configured in the UI. Use HTTPS or loopback HTTP. |
| `SPOOL_ADMIN_ASSETS` | Built client directory. The image configures it automatically. A source build defaults to `web/dist`. |

## Roles and responsibilities

| Role | Access |
| --- | --- |
| Viewer | Resource inventory, message metadata and fan-out, health, charts and redacted diagnostics. |
| Operator | Viewer access plus audited payload viewing and download, dead-letter redrive and retention previews. |
| Admin | Operator access plus resource management, subscription filters, API keys, console roles, retention execution, configuration and audit history. |

Console roles apply across broker namespaces and are keyed by the OIDC issuer and subject. Application publish and consume grants remain namespace- and target-scoped. The broker checks console roles per request and rechecks them while streaming. Public sessions use HttpOnly, SameSite and Secure cookies. Mutations require the expected browser origin and a session-bound CSRF token. Sessions are held in memory and end on restart. The recovery session lasts up to 15 minutes. Public sessions have a 30-minute idle limit and an eight-hour absolute limit.

## Work with resources and deliveries

- **Queues** list persisted deliveries. **Topics** list published messages and their persisted fan-out. **Subscriptions** list deliveries for that subscription. Filter by state, subject prefix, ID or acceptance time. The first page can refresh automatically.
- The broker distinguishes stored delivery state from time-based views such as ready, delayed, expired lease or TTL due. Inspection uses read-only SQL and does not trigger recovery. Lease tokens stay out of responses. Payloads are displayed as text or downloaded as bytes.
- Editing a subscription filter affects future publications. A resource must be empty and unreferenced before deletion. API-key secrets are returned once when issued. Revocation retains the key record and its audit history.
- In **Dead letters**, select individual rows or all dead letters on a page. You can accumulate up to 100 selections across pages, then choose **Redrive selected**. Each new copy gets a fresh delivery and attempt budget at its original queue or exact subscription, with the original payload and TTL duration.
- **Redrive and keep** leaves the originals in the delivery lists. **Redrive and remove** sends the copies and removes the originals from their queue or subscription, the dead-letter list, and current dead-letter counts in the same transaction. The audit log and message history record the removal. Repeating the operation returns the existing copy. Choosing **Redrive and remove** later can remove a previously kept original without sending another copy.
- **Retention** supports a dry run and explicit application. The same [retention rules](operations.md#retention) apply to the console and broker operations API. The store checks eligibility again when the operator applies a preview.

## Apply and restore configuration

On first enablement, SPOOL imports application authorization, broker OAuth2 validation, webhook binding and monitoring from the environment and referenced TOML files. The active revision is stored in the broker database. Subsequent startups load the active revision, even if the console is disabled. Manage further changes in the console after the first import.

Validate changes before applying if you want to check syntax, resource references and signing-key reachability. Apply rechecks the configuration and commits a new revision. Restoring one of the last 50 revisions creates another revision. Concurrent edits produce a revision conflict and can be reloaded. Application authorization and OAuth2 changes apply to new requests. A changed webhook or monitoring sampler switches after the previous instance has shut down.

For example, this authorization policy lets an application called `worker` publish and consume on `demo/jobs`. Create the namespace and queue first. Issue that application a key under **Access** after applying the policy.

```toml
[[applications]]
namespace = "demo"
application = "worker"
publish = ["queue:jobs"]
consume = ["queue:jobs"]
```

Binding, volume paths, bootstrap tokens, administrative OIDC credentials, the outbound allowlist and OTLP export are deployment settings. Change them in the deployment and restart. The console shows selected runtime settings and fixed broker limits. Backup the primary SQLite database to retain console roles, revisions, audit events and redrive markers.

## Read the charts

The browser streams samples over server-sent events. Global signals are collected on a five-second interval. The opened resource is sampled from SQLite without using the StorageActor. Configure up to 32 targets under **Telemetry history** for historical resource charts. Use references such as `demo queue:jobs`, `demo topic:events` or `demo subscription:events/notifications`, one per line. Historical target samples run every 15 seconds. Live inspection works without a target history entry. Displays leave gaps if samples are missing.

The console retains up to 24 hours of recent metrics and diagnostics in a separate SQLite file named `<broker-db>.telemetry.sqlite`. It bounds storage and the diagnostic queue, keeps an approximate 10% trace sample by trace ID, and retains roughly 50,000 recent diagnostic rows at most. Signals are for troubleshooting. The administrative audit log lives in the primary database. If you back up the primary database alone, local chart and diagnostic history stays on the original instance.

Throughput shows counter rates. Percentiles shown in the console are estimates derived from histogram buckets. The console works with `SPOOL_TELEMETRY=off`. Set `SPOOL_TELEMETRY=otlp` to also send signals to your own collector.

## Source and verification

| Module | Responsibility |
| --- | --- |
| [Admin router](../src/broker/admin/mod.rs) | Browser routes, static assets, access enforcement, audit and isolation of the recovery listener |
| [Sessions](../src/broker/admin/session.rs) | Identity discovery, code exchange, token verification, session lifetime and recovery |
| [Inspection](../src/broker/admin/inspect.rs) | Bounded read-only SQLite access, message pages, payloads and backlog counts |
| [Configuration](../src/broker/admin/configuration.rs) | Validation, revisions, hot application and resource reference protection |
| [Administrative storage](../src/broker/store/administration.rs) | Transactional resource changes, redrive, roles and revisions |
| [Console telemetry](../src/broker/admin/telemetry.rs) | Signal collection, scoped sampling, retention and streaming data |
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
