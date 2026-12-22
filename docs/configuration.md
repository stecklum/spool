# Configuration and deployment

The [quickstart](quickstart.md) shows the default container setup. The broker reads environment variables at process start. Apply changes by restarting the process or recreating the container with the same data volume. For separate workload and operator access, set `SPOOL_AUTH_CONFIG` and apply application permissions with `spoolctl`. [Authentication profiles](auth-profiles.md)

## Broker settings

[`config`](../src/config.rs) owns socket address validation and configuration errors. [`config::broker`](../src/config/broker.rs) loads the environment, parses optional configuration files, and checks that related settings are supplied together. The runtime verifies references to persisted resources before serving requests.

| Setting | Default | Behavior |
| --- | --- | --- |
| `SPOOL_BIND_ADDR` | `127.0.0.1:3000` | Numeric IPv4 or IPv6 socket address. The default container profile listens on `0.0.0.0:3000` inside the container. Publish the port on host loopback for local access. |
| `SPOOL_ALLOW_REMOTE_BIND` | Unset | Set to `1` to allow a non-loopback listener. Other explicit values prevent startup. |
| `SPOOL_BROKER_DB` | `spool.db` in the binary, `/var/lib/spool/spool.db` in the image | SQLite file path. Relative paths resolve from the process working directory. |
| `SPOOL_AUTH_CONFIG` | Required for these profiles | Path to the mounted TOML file for the [standalone or federated profile](auth-profiles.md). |
| `SPOOL_MONITORING_CONFIG` | Unset | [Monitoring targets TOML](operations.md#target-statistics). |
| `SPOOL_WEBHOOK_NAMESPACE` | Unset | Namespace containing the webhook's delivery target. |
| `SPOOL_WEBHOOK_TARGET` | Unset | `queue:<name>` or `subscription:<topic>/<name>`. |
| `SPOOL_WEBHOOK_URL` | Unset | Operator-defined HTTP(S) destination with a host. Set all three webhook variables together. |
| `SPOOL_TELEMETRY` | `off` in the default container profile, `otlp` otherwise | Use `off` for local logging or `otlp` to also export OpenTelemetry signals. Console telemetry stays local in both modes. |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | `http://localhost:4317` | OTLP/gRPC endpoint for all signals. The signal-specific OTLP endpoint variables can override it. |
| `RUST_LOG` | `spool=info,opentelemetry_sdk=warn,opentelemetry_otlp=warn` | Local log filter. Unset or invalid filters use the built-in value. |

## Container files and permissions

| Container path | Typical mount | Access |
| --- | --- | --- |
| `/var/lib/spool` | Named Docker volume or dedicated local directory | Writable by UID/GID `10001`. SQLite uses the database directory for the database, WAL and shared-memory sidecar files. |
| `/etc/spool` | Directory with operator-owned TOML files | Read-only mount. The broker user needs directory traversal and file read permissions. On rootful Linux, owner root and group `10001` with modes `0750` for directories and `0640` for files are sufficient. |
| Control socket directory, for example `/run/spool-control` | Dedicated mount | Owned by UID `10001`. Give the operator group access without permission to write to the directory. |
| OIDC client secret file, federated profile | Single read-only mount under `/run/secrets` | Readable by the broker user. Use the same path in `management.oidc.client_secret_file`. |

Use one broker process per database and a persistent local filesystem. For bind-mounted data volumes and user namespaces, check the ownership visible inside the container before starting the broker. Keep the same data volume across container upgrades and configuration changes.

Provision namespaces and delivery targets before applying a policy that references them. Apply the policy through the private control socket. The federated profile can initialize with the IdP unavailable. Only requests that require unavailable signing keys fail. Check `docker logs spool` if startup exits before readiness.

## Network and TLS

Choose how the proxy reaches the broker.

| Topology | Broker exposure | Proxy upstream |
| --- | --- | --- |
| Proxy runs on the Docker host | Publish `127.0.0.1:3000:3000` as shown in the quickstart. | `http://127.0.0.1:3000` |
| Proxy runs in a container | Attach both containers to the same private Docker network with `--network <name>`. Leave the broker port unpublished. | `http://spool:3000` when the broker container is named `spool`. |
| Client runs on the same host for development | Publish the port on loopback. | Connect directly via HTTP on loopback. |

For deployed clients, terminate HTTPS at the proxy or load balancer and retain the original path and `Authorization` header. Keep the upstream connection private. Configure each hop's timeout to cover a receive that waits up to 30 seconds. A 60-second response timeout accommodates the SDK and network overhead. Disable generic proxy retries for broker writes, since a connection failure can follow a successful commit.

To carry AMQP on the same TLS origin, enable [AMQP over secure WebSockets](amqp.md#amqp-over-secure-websockets) in `SPOOL_AUTH_CONFIG`. The data listener accepts `GET /amqp` upgrades only from configured proxy IPs with exactly one `X-Forwarded-Proto` value of `https` or `wss`. Keep the upstream private. The proxy must discard client-supplied values and derive the header from the incoming TLS connection.

Probe `/livez` for the HTTP server and `/readyz` for load-balancer routing. Use a graceful stop budget, such as the container's example `--stop-timeout 60`, to allow the runtime to drain and flush. [Runtime and readiness](runtime.md) · [Backup, restore and upgrade](operations.md#backup-and-restore)
