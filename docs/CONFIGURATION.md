# Configuration

The broker reads these variables at process start. Relative paths resolve from its working directory. The production Compose file mounts configuration read-only under `/etc/spool` and stores the database separately. Apply changes with a graceful restart. [Installation and bootstrap](../README.md)

## Process and listener

| Variable | Default | Behavior |
| --- | --- | --- |
| `SPOOL_BIND_ADDR` | `127.0.0.1:3000` | Numeric IPv4 or IPv6 socket address with a port, such as `[::1]:3000`. Invalid or disallowed addresses and bind failures prevent startup. |
| `SPOOL_ALLOW_REMOTE_BIND` | Unset | Set to `1` to allow a non-loopback address such as `0.0.0.0:3000` on a Docker network. Any other set value is invalid. With the variable unset, IPv4 and IPv6 loopback are allowed. |
| `SPOOL_BROKER_DB` | `spool.db` | SQLite database path. Empty paths, unusable databases, migration errors and unsupported newer schemas prevent startup. The broker needs write access to the persistent directory and its SQLite sidecar files. |

## Bootstrap, authorization, and outbound connections

| Variable | Default | Behavior |
| --- | --- | --- |
| `SPOOL_API_TOKEN` | Unset | Exactly 64 hexadecimal ASCII characters without a newline. Configure exactly one of the two bootstrap token sources. An empty set value counts as a source and is invalid. |
| `SPOOL_API_TOKEN_FILE` | Unset | Path to a UTF-8 file of at most 1,024 bytes readable by the broker UID. SPOOL removes at most one trailing LF or CRLF. Exactly 64 hexadecimal ASCII characters must remain. |
| `SPOOL_AUTHORIZATION_CONFIG` | Unset | TOML policy with resource permissions by namespace and application. Without it, the application policy is empty. Invalid files and unknown namespaces prevent startup. |
| `SPOOL_OAUTH2_CONFIG` | Unset | TOML file with issuer, audience, HTTPS JWKS URL and application identity mappings. Invalid files, unknown namespaces and a failed initial JWKS fetch prevent startup. |
| `SPOOL_MONITORING_CONFIG` | Unset | TOML file of up to 32 distinct queues or subscriptions. Invalid files and unknown targets prevent startup. Target statistics are disabled without this file. |
| `SPOOL_WEBHOOK_NAMESPACE` | Unset | Namespace for the built-in webhook consumer. Invalid or unknown namespaces prevent startup. |
| `SPOOL_WEBHOOK_TARGET` | Unset | `queue:<name>` or `subscription:<topic>/<name>`. Invalid or unknown targets prevent startup. |
| `SPOOL_WEBHOOK_URL` | Unset | HTTP(S) URL with a host and without credentials or a fragment. Invalid URLs prevent startup. The broker handles delivery failures at runtime. |

Configure the three webhook variables together. Register namespaces and targets before enabling policies or integrations that refer to them. Use application API keys or OAuth2 access tokens for application requests. Compose uses `/run/secrets/spool_bootstrap` for the bootstrap token file. On rootful Docker the host file can be owned by `10001:10001` with mode `0400`. Check the mapped ownership and container read access when using a user namespace.

## Telemetry

| Variable | Default | Behavior |
| --- | --- | --- |
| `SPOOL_TELEMETRY` | `otlp` | `otlp` exports traces, metrics and logs over gRPC. `off` retains local structured logs. Other values prevent startup. |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | `http://localhost:4317` | Shared OTLP/gRPC endpoint. Signal-specific endpoints can override it. Inside Docker, localhost refers to the broker container. A temporarily unreachable collector is independent of readiness. |
| `RUST_LOG` | `spool=info,opentelemetry_sdk=warn,opentelemetry_otlp=warn` | Filter for local and exported tracing events. Missing and invalid filters use the built-in default. |

Each exporter has a two-second export timeout. Shutdown allows up to three seconds for each of the three providers, in addition to the broker shutdown. Export and provider errors are reported locally. The exit status follows the broker result. [Operations guide](OPERATIONS.md) · [OTLP environment variables](https://opentelemetry.io/docs/specs/otel/protocol/exporter/)
