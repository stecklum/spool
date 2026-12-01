# SPOOL

SPOOL is a persistent message broker for queues and topic subscriptions. It serves an HTTP API under `/v1` and provides a typed .NET SDK.

| Product | Distribution |
| --- | --- |
| Broker container | [`stecklum/spool` on Docker Hub](https://hub.docker.com/r/stecklum/spool), Linux amd64 and arm64 |
| .NET SDK | [`Spool.Client` on NuGet.org](https://www.nuget.org/packages/Spool.Client), .NET 10 |

## Run the broker

This setup uses rootful Docker on Linux. The container runs as UID and GID `10001`. If your runtime maps user IDs, adjust the mounted files' ownership accordingly.

Create a working directory, a bootstrap token and the container settings.

```sh
mkdir -p spool/config
cd spool
(umask 077; set -C; openssl rand -hex 32 > bootstrap.token)
sudo chown 10001:10001 bootstrap.token
sudo chmod 0400 bootstrap.token

cat > spool.env <<'ENV'
SPOOL_BIND_ADDR=0.0.0.0:3000
SPOOL_ALLOW_REMOTE_BIND=1
SPOOL_API_TOKEN_FILE=/run/secrets/spool_bootstrap
SPOOL_TELEMETRY=off
ENV
```

Run the image with a persistent data volume and a host port bound to loopback.

```sh
docker volume create spool-data
docker run -d --name spool --restart unless-stopped --stop-timeout 60 \
  --publish 127.0.0.1:3000:3000 \
  --env-file spool.env \
  --mount type=volume,source=spool-data,target=/var/lib/spool \
  --mount "type=bind,source=$PWD/config,target=/etc/spool,readonly" \
  --mount "type=bind,source=$PWD/bootstrap.token,target=/run/secrets/spool_bootstrap,readonly" \
  stecklum/spool:1.0.0-rc.1

curl --fail --retry 10 --retry-connrefused --retry-delay 1 http://127.0.0.1:3000/readyz
```

`/livez` checks that the HTTP server responds. `/readyz` checks that the SQLite actor is responding. For remote clients, terminate TLS at an HTTPS reverse proxy or load balancer of your choice and forward to the broker over a private connection. Pass through the `Authorization` header and allow at least 60 seconds for an HTTP exchange to accommodate long polling. Disable automatic proxy retries for broker writes.

If your proxy also runs in a container, attach both containers to the same private Docker network with `--network <name>`. Omit `--publish` and use `http://spool:3000` as the proxy upstream.

Run one broker per database and keep the entire SQLite data directory on persistent local storage. Use SQLite's online backup API for live backups, such as the `.backup` command, and verify a restore before relying on it. Committed changes can still reside in the WAL.

## Create a queue and an application credential

From the same directory, use the bootstrap token to create the namespace, queue and API key. The key is returned once. Store it in the application's secret store.

```sh
base=http://127.0.0.1:3000
bootstrap=$(sudo cat bootstrap.token)
admin() {
  printf 'Authorization: Bearer %s\n' "$bootstrap" |
    curl --fail-with-body --silent --show-error --header @- \
      --header 'Content-Type: application/json' "$@"
}
admin "$base/v1/namespaces" --data '{"name":"demo"}'
admin "$base/v1/namespaces/demo/queues" --data '{"name":"jobs"}'
admin "$base/v1/namespaces/demo/api-keys" --data '{"application":"worker"}'
unset bootstrap
```

Save this policy as `config/authorization.toml`, readable by the container user.

```toml
[[applications]]
namespace = "demo"
application = "worker"
publish = ["queue:jobs"]
consume = ["queue:jobs"]
```

Add `SPOOL_AUTHORIZATION_CONFIG=/etc/spool/authorization.toml` to `spool.env`. Run `docker stop spool && docker rm spool`, then repeat the `docker run` and readiness commands above with the same volume. The application can now publish and receive using its API key. Reserve the bootstrap token for administration.

## Optional configuration

| Setting | Use |
| --- | --- |
| `SPOOL_BROKER_DB` | SQLite path. The image defaults to `/var/lib/spool/spool.db`. |
| `SPOOL_OAUTH2_CONFIG` | TOML file for an optional OAuth2 provider and identity bindings. |
| `SPOOL_TELEMETRY` | Set to `off` for local logs or to `otlp` to export traces, metrics and logs. |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | gRPC endpoint for your telemetry backend when OTLP is enabled. |
| `SPOOL_MONITORING_CONFIG` | TOML file with up to 32 `[[targets]]` entries, each with a `namespace` and a `target` such as `queue:jobs`. |
| `SPOOL_WEBHOOK_NAMESPACE`, `SPOOL_WEBHOOK_TARGET`, `SPOOL_WEBHOOK_URL` | Set together to forward deliveries from an existing queue or subscription to an HTTP(S) endpoint. |

Create the resources referenced by a configuration before enabling it. For OAuth2, supply an issuer, exact audience, HTTPS JWKS URL, and a binding from the token's `sub` and `client_id` to an application in the authorization policy. SPOOL accepts RS256 JWT access tokens with the RFC 9068 profile and a lifetime of at most 3,600 seconds.

```toml
issuer = "https://identity.example.org/"
audience = "https://spool.example.org"
jwks_url = "https://identity.example.org/.well-known/jwks.json"

[[bindings]]
subject = "worker-client@clients"
client_id = "worker-client"
namespace = "demo"
application = "worker"
```

Save the file as `config/oauth2.toml`, add `SPOOL_OAUTH2_CONFIG=/etc/spool/oauth2.toml` to `spool.env`, and recreate the container. The broker retrieves the signing keys at startup.

## Use the .NET SDK

```sh
dotnet add package Spool.Client --version 1.0.0-rc.1
```

The [SDK README](sdk/dotnet/Spool.Client/README.md) shows how to publish, receive and complete deliveries with an application credential. Consumers should apply side effects idempotently because a delivery may recur after a failed settlement or expired lease.

[Release versions and image digests](https://github.com/stecklum/spool/releases) · [MIT license](LICENSE)
