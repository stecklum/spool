# Broker runtime

## Process entry points

[`main.rs`](../src/main.rs) starts a single-threaded Tokio runtime. [`lib.rs`](../src/lib.rs) loads the authentication configuration, initializes telemetry under the service name `spool`, and runs the broker. The SQLite worker runs on its own OS thread. Statistics sampling and provider shutdown use blocking tasks. [`broker/mod.rs`](../src/broker/mod.rs) assembles the domain, storage, security, HTTP and operations modules.

## Startup sequence

[`broker::runtime`](../src/broker/runtime.rs) starts the SQLite worker and supervises the broker across configuration paths. The worker opens the database and applies pending migrations before accepting commands.

- With container defaults on a fresh database, migrations, the starter queue and the initial policy commit together. The local console runs on port 3001. A recorded local installation resumes from the stored database. Existing explicitly configured databases require their authentication configuration.
- With `SPOOL_AUTH_CONFIG`, the runtime loads the stored access policy and prepares the private control socket and data listener. It also prepares the management and AMQP listeners when configured.
- With token-based configuration, the runtime validates the actual HTTP bind address, checks configured namespaces and monitoring targets, and loads the initial OAuth2 signing keys when configured.

After configuration and listener setup, the same supervisor runs the HTTP servers, storage health monitor and configured background tasks. The readiness and statistics gauges stay registered while the supervisor drains those tasks. See the [broker configuration](configuration.md#broker-settings) for bind and authentication settings.

An unusable database or optional configuration can prevent startup. A temporary OTLP export failure is handled independently of readiness. Use `/readyz` to confirm that the broker can serve work after binding.

## Health and readiness

[`broker::health`](../src/broker/health.rs) samples the storage actor every second. It tries to reserve a command slot, so a saturated queue can skip a check. Only one check is outstanding. The worker makes a small read against the messages table and can succeed on an empty database. The result is published in a shared snapshot.

| Endpoint | What it checks | Response |
| --- | --- | --- |
| `GET /livez` | The HTTP server can answer. | HTTP 200 with `ok`. |
| `GET /readyz` | The last completed storage check succeeded less than three seconds ago and shutdown is inactive. | HTTP 200 when ready, HTTP 503 at startup, after failure or when the snapshot has expired. |

Both probes are unauthenticated. The readiness handler reads the snapshot without issuing a new storage command. Readiness covers actor responsiveness and a SQLite read. In the standalone and federated profiles, both `/readyz` and `spool.broker.ready` also require a published access policy. Windows of storage write unavailability require operational signals or a separate end-to-end probe.

## Receive telemetry

The HTTP duration metric includes time spent waiting for messages. A receive does not create an HTTP span covering that wait. SPOOL records storage work as it happens and emits a short `spool.broker.receive.result` span when it returns deliveries or encounters an error. Empty, successful polls have no result span.

## Shutdown and failure propagation

On Unix, all configuration paths handle SIGINT and SIGTERM through the same shutdown function. The supervisor also cancels the shared shutdown token when a supervised component fails or returns unexpectedly. This flips readiness immediately and tells Axum to drain the server. An already accepted long poll can wait for its normal deadline and return an empty batch.

The webhook worker finishes its in-flight batch, the sampler joins its last blocking task, and the health monitor releases its handle. The runtime waits for the component tasks, drops the remaining storage handles and joins the storage thread. Commands already accepted by the actor can still complete after a client disconnects. The process then shuts down telemetry providers with bounded time for each signal.

Use a graceful container stop for normal maintenance. A forced exit leaves SQLite to recover committed WAL contents on restart. [Storage and commit boundaries](storage.md#the-sqlite-store) · [Crash tests](testing.md#process-crash-and-restore-tests)
