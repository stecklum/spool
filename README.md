# SPOOL

SPOOL is a persistent message broker for queues and topic subscriptions. It offers an HTTP API under `/v1` and a typed .NET SDK.

- [stecklum/spool on Docker Hub](https://hub.docker.com/r/stecklum/spool) for Linux amd64 and arm64.
- [Spool.Client on NuGet.org](https://www.nuget.org/packages/Spool.Client) for .NET 10.
- [MIT license](LICENSE).

```sh
docker pull stecklum/spool:1.0.0-rc.1
dotnet add package Spool.Client --version 1.0.0-rc.1
```

## Operating model

Run one broker process per SQLite database. Keep the entire database directory on persistent local storage. In WAL mode, committed data can still reside in the WAL. The broker acknowledges writes after commit, and a lost HTTP response can leave the outcome unknown. Deliveries can recur, so consumers should apply side effects idempotently.

For internet-facing deployments, terminate TLS at a reverse proxy. The production Compose example uses Traefik over a shared Docker network and leaves the broker port unpublished on the host. Telemetry is independent of broker readiness.

## Installation

The production example requires Docker Compose v2, an existing Traefik instance with an HTTPS entry point and certificate resolver, DNS, and the `curl`, `jq`, `openssl`, and `sqlite3` tools. Use the release tag or the digest listed in the [release notes](https://github.com/stecklum/spool/releases).

Prepare the directories and a bootstrap secret. These commands assume rootful Docker with the default UID mapping. Check the mapped IDs if your Docker setup uses namespaces.

```sh
sudo install -d -o 10001 -g 10001 -m 0750 /srv/spool/data
sudo install -d -o root -g 10001 -m 0750 /srv/spool/config
sudo install -d -o root -g root -m 0700 /srv/spool/secrets
sudo sh -c 'set -eu; set -C; umask 077; openssl rand -hex 32 > /srv/spool/secrets/spool_bootstrap
  chown 10001:10001 /srv/spool/secrets/spool_bootstrap
  chmod 0400 /srv/spool/secrets/spool_bootstrap'
```

Create `/srv/spool/production.env` and substitute the actual hostname, network, entry point and resolver. Confirm that Traefik is attached to the shared network and that DNS points to its HTTPS endpoint.

```dotenv
SPOOL_IMAGE=stecklum/spool:1.0.0-rc.1
SPOOL_HOSTNAME=spool.example.org
SPOOL_TRAEFIK_NETWORK=traefik-public
SPOOL_TRAEFIK_ENTRYPOINT=websecure
SPOOL_TRAEFIK_CERTRESOLVER=letsencrypt
SPOOL_DATA_DIR=/srv/spool/data
SPOOL_CONFIG_DIR=/srv/spool/config
SPOOL_BOOTSTRAP_SECRET=/srv/spool/secrets/spool_bootstrap
SPOOL_TELEMETRY=off
```

```sh
spool_compose() {
  docker compose --project-name spool --env-file /srv/spool/production.env -f ops/compose.production.yml "$@"
}
spool_compose config --quiet
spool_compose up -d
spool_compose exec -T spool sh -c 'test "$(id -u):$(id -g)" = 10001:10001 &&
  test -r /run/secrets/spool_bootstrap && test -w /var/lib/spool'
curl --fail --silent --show-error --retry-all-errors --retry 15 \
  --retry-delay 2 --retry-max-time 35 --max-time 5 https://spool.example.org/readyz
```

The container probes `/livez` and Traefik checks `/readyz`. Set the Traefik write timeout to accommodate a 30-second long poll plus authentication and network time. For example, use a 60-second write timeout. Check timeouts on intermediate proxies as well. A general proxy retry policy can repeat writes with unknown outcomes.

## Bootstrap

On an empty database, start with the bootstrap secret before enabling policies that refer to registered resources. The following example creates a namespace, queue, topic, subscription, and application API key.

```sh
base=https://spool.example.org
bootstrap=$(sudo cat /srv/spool/secrets/spool_bootstrap)
admin() {
  printf 'Authorization: Bearer %s\n' "$bootstrap" |
    curl --fail-with-body --silent --show-error --header @- \
      --header 'Content-Type: application/json' "$@"
}
admin "$base/v1/namespaces" --data '{"name":"demo"}'
admin "$base/v1/namespaces/demo/queues" --data '{"name":"jobs"}'
admin "$base/v1/namespaces/demo/topics" --data '{"name":"work"}'
admin "$base/v1/namespaces/demo/topics/work/subscriptions" --data '{"name":"audit","filters":["work.*"]}'

issued=$(admin "$base/v1/namespaces/demo/api-keys" --data '{"application":"dotnet-demo"}')
SPOOL_CLIENT_API_KEY=$(printf '%s' "$issued" | jq -er .apiKey)
export SPOOL_CLIENT_API_KEY
unset issued bootstrap
```

SPOOL returns the full API key only when it is issued. Store it in the application's secret store. Install an authorization policy matching the issued identity.

```sh
sudo install -m 0640 -o root -g 10001 /dev/stdin /srv/spool/config/authorization.toml <<'POLICY'
[[applications]]
namespace = "demo"
application = "dotnet-demo"
publish = ["queue:jobs", "topic:work"]
consume = ["queue:jobs", "subscription:work/audit"]
POLICY
```

Add `SPOOL_AUTHORIZATION_CONFIG=/etc/spool/authorization.toml` to `production.env`, then run `spool_compose stop spool` and `spool_compose up -d spool`. Once readiness returns, use an application credential for publish and receive operations. For OAuth2, monitoring, and webhooks, configure targets after creating the resources they reference. [Configuration reference](docs/CONFIGURATION.md)

## .NET client

Use the [SDK guide](sdk/dotnet/Spool.Client/README.md) for API keys, OAuth2, publishing, polling, settlement and the hosted consumer.

Open `Spool.slnx` to develop the SDK. `global.json` pins the .NET SDK and can resolve a local installation under `.dotnet/`. The demo uses the queue and key created during bootstrap.

```sh
export SPOOL_CLIENT_BASE_ADDRESS=https://spool.example.org
dotnet run --project examples/dotnet/Spool.Demo -- publish sample-job
dotnet run --project examples/dotnet/Spool.Demo -- consume
```

## Further documentation

- [Configuration reference](docs/CONFIGURATION.md)
- [Health, telemetry, retention, and backups](docs/OPERATIONS.md)
- [Upgrade and restore](docs/UPGRADE.md)
- [Crash consistency and reproducible checks](docs/CRASH_CONSISTENCY.md)
- [Release and artifact verification](docs/RELEASE.md)
- [Run and interpret benchmarks](benchmarks/README.md)
