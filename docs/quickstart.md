# Quickstart

Run SPOOL in the [standalone profile](auth-profiles.md#standalone-setup), create `demo/jobs`, and process a message. The commands use rootful Docker on Linux, `sudo`, and `curl`. Run them as an operator account with Docker access. Use a new directory, an unused port, and a fresh Docker volume. If the selected image tag has yet to be published, run `docker build -t spool:local .` at the repository root and use `spool:local` as the image name below.

## 1. Run SPOOL

Set up a persistent volume, a private Unix socket for local administration, and a directory for the demo application key.

```sh
mkdir spool-demo
cd spool-demo
operator_uid=$(id -u)
operator_gid=$(id -g)
mkdir -m 0755 config
mkdir -m 0700 secrets
sudo install -d -o 10001 -g "$operator_gid" -m 2750 control

cat > config/auth.toml <<EOF
version = 1

[data.api_keys]
enabled = true
max_ttl = "24h"

[control]
socket = "/run/spool-control/admin.sock"
allowed_uids = [$operator_uid]
EOF
chmod 0644 config/auth.toml

docker volume create spool-demo-data
docker run -d --name spool --stop-timeout 60 \
  --publish 127.0.0.1:3000:3000 \
  --env SPOOL_BIND_ADDR=0.0.0.0:3000 --env SPOOL_ALLOW_REMOTE_BIND=1 \
  --env SPOOL_AUTH_CONFIG=/etc/spool/auth.toml --env SPOOL_TELEMETRY=off \
  --mount type=volume,source=spool-demo-data,target=/var/lib/spool \
  --mount "type=bind,source=$PWD/config,target=/etc/spool,readonly" \
  --mount "type=bind,source=$PWD/control,target=/run/spool-control" \
  --mount "type=bind,source=$PWD/secrets,target=/run/spool-secrets" \
  tstecklum/spool:1.0.0-rc.4

curl --fail --retry 10 --retry-connrefused --retry-delay 1 \
  http://127.0.0.1:3000/livez
```

The broker can accept local administration commands as soon as its HTTP listener starts. Readiness also requires an active policy. If startup fails, check `docker logs spool` and the container-side mount permissions. [Configuration reference](configuration.md#container-files-and-permissions)

## 2. Create the queue and issue a key

Save this policy as `config/policy.toml`. It allows a single demo worker to publish and consume on `demo/jobs`.

```toml
version = 1

[[applications]]
namespace = "demo"
application = "worker"
publish = ["queue:jobs"]
consume = ["queue:jobs"]
```

Use the `spoolctl` binary included in the container. Run it with the operator UID and GID so it can connect to the Unix socket and save the application key.

```sh
spoolctl() {
  docker exec --user "$operator_uid:$operator_gid" spool \
    spoolctl --socket /run/spool-control/admin.sock "$@"
}

spoolctl namespace create demo
spoolctl queue create --namespace demo jobs
spoolctl policy apply --file /etc/spool/policy.toml
spoolctl api-key issue --namespace demo --application worker --ttl 24h \
  --secret-out /run/spool-secrets/worker.key

curl --fail --retry 10 --retry-all-errors --retry-delay 1 \
  http://127.0.0.1:3000/readyz
```

The key is saved once in `secrets/worker.key` with mode `0600`. Store it in your application's secret store outside version control.

## 3. Publish and process a job

In a .NET 10 console project, install `Spool.Client` and set `SPOOL_CLIENT_API_KEY` to the contents of `secrets/worker.key`. Run the [publish and receive example](../README.md#publish-and-receive-from-net) as `Program.cs`. Expect a receipt with outcome `Created`, followed by the JSON payload printed by the consumer. The SDK completes the lease, so a subsequent receive against the isolated queue returns an empty batch.

If the package has yet to be published, add a project reference to `sdk/dotnet/Spool.Client/Spool.Client.csproj` from your local checkout in place of the package reference. The same C# code uses either build.

For a raw HTTP client, follow the [publish, receive and complete exchange](http-api.md#example-queue-lifecycle). Use the same key and queue for either client.

## Next steps

- Use separate producer and consumer identities with narrower [authorization policies](security.md#resource-authorization).
- Route events to independent subscribers with [topics and subject filters](messaging.md#routing-resources).
- Connect a deployed application over [HTTPS](configuration.md#network-and-tls).
- Keep background handlers running with the [.NET hosted consumer](dotnet-sdk.md#hosted-consumer).
