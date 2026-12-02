# Quickstart

Run a broker, create `demo/jobs`, and process a message. The commands use rootful Docker on Linux, `openssl`, and `curl`. Use a new directory and an unused port. If you are working from source before the first published release, run `docker build -t spool:local .` at the repository root and use `spool:local` as the image name below.

This example uses legacy bootstrap authentication. For expiring application keys and local setup with `spoolctl`, use the [standalone profile](auth-profiles.md#standalone-setup).

## 1. Run SPOOL

Create a private bootstrap token. The image reads it as UID and GID `10001`.

```sh
mkdir -p spool/config
cd spool
(umask 077; set -C; openssl rand -hex 32 > bootstrap.token)
sudo chown 10001:10001 bootstrap.token
sudo chmod 0400 bootstrap.token
```

Save the following as `spool.env`.

```dotenv
SPOOL_BIND_ADDR=0.0.0.0:3000
SPOOL_ALLOW_REMOTE_BIND=1
SPOOL_API_TOKEN_FILE=/run/secrets/spool_bootstrap
SPOOL_TELEMETRY=off
```

Start the container and wait for storage readiness.

```sh
docker volume create spool-data
docker run -d --name spool --restart unless-stopped --stop-timeout 60 \
  --publish 127.0.0.1:3000:3000 --env-file spool.env \
  --mount type=volume,source=spool-data,target=/var/lib/spool \
  --mount "type=bind,source=$PWD/config,target=/etc/spool,readonly" \
  --mount "type=bind,source=$PWD/bootstrap.token,target=/run/secrets/spool_bootstrap,readonly" \
  tstecklum/spool:1.0.0-rc.1

curl --fail --retry 10 --retry-connrefused --retry-delay 1 \
  http://127.0.0.1:3000/readyz
```

A ready broker returns HTTP 200. If startup fails, check `docker logs spool` and the token file's container-side permissions. [Configuration reference](configuration.md#container-files-and-permissions)

## 2. Create the queue and issue a key

Use the bootstrap token for these three administration requests. The shell function passes the credential through stdin.

```sh
base=http://127.0.0.1:3000
bootstrap=$(sudo cat bootstrap.token)
admin() {
  printf 'Authorization: Bearer %s\n' "$bootstrap" |
    curl --fail-with-body --silent --show-error --header @- \
      --header 'Content-Type: application/json' --write-out '\n' "$@"
}
admin "$base/v1/namespaces" --data '{"name":"demo"}'
admin "$base/v1/namespaces/demo/queues" --data '{"name":"jobs"}'
admin "$base/v1/namespaces/demo/api-keys" --data '{"application":"worker"}'
unset bootstrap
```

Store the returned `apiKey` in your application's secret store. The broker discloses the key only on issuance. Save this authorization policy as `config/authorization.toml` with permissions that allow the container user to read it.

```toml
[[applications]]
namespace = "demo"
application = "worker"
publish = ["queue:jobs"]
consume = ["queue:jobs"]
```

Add `SPOOL_AUTHORIZATION_CONFIG=/etc/spool/authorization.toml` to `spool.env`. Run `docker stop spool && docker rm spool`, then repeat the `docker run` and readiness commands from step 1 with the same `spool-data` volume. The original namespace, queue, and key are in that volume.

## 3. Publish and process a job

In a .NET 10 console project, install `Spool.Client` and supply the issued key in the `SPOOL_CLIENT_API_KEY` environment variable. Run the [publish and receive example](../README.md#publish-and-receive-from-net) as `Program.cs`. Expect a receipt with outcome `Created`, followed by the JSON payload printed by the consumer. The SDK completes the lease, so a subsequent receive against the isolated queue returns an empty batch.

If the package has yet to be published, add a project reference to `sdk/dotnet/Spool.Client/Spool.Client.csproj` from your local checkout in place of the package reference. The same C# code uses either build.

For a raw HTTP client, follow the [publish, receive and complete exchange](http-api.md#example-queue-lifecycle). Use the same key and queue for either client.

## Next steps

- Use separate producer and consumer identities with narrower [authorization policies](security.md#resource-authorization).
- Route events to independent subscribers with [topics and subject filters](messaging.md#routing-resources).
- Connect a deployed application over [HTTPS](configuration.md#network-and-tls).
- Keep background handlers running with the [.NET hosted consumer](dotnet-sdk.md#hosted-consumer).
