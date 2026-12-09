# Quickstart

Start a local broker with Docker, set your admin password in the web console, and send a message to the built-in queue. Use Docker on a trusted host and a fresh named volume. The commands below build the container from this checkout.

## 1. Start the broker

```sh
docker build -t spool:local .
docker run -d --name spool \
  --publish 127.0.0.1:3000:3000 \
  --publish 127.0.0.1:3001:3001 \
  --mount type=volume,source=spool-local-data,target=/var/lib/spool \
  spool:local

curl --fail --retry 10 --retry-all-errors --retry-delay 1 \
  http://127.0.0.1:3000/readyz
```

On first start, SPOOL creates the namespace `default`, the queue `jobs`, and the application identity `starter`. This identity can publish and consume on `default/jobs`. The broker is ready when storage and the initial policy are active. Application requests still require a valid key.

## 2. Open the console

Generate a one-time code on the Docker host. It expires in ten minutes. Generating a new code replaces the previous one.

```sh
docker exec spool spoolctl setup-code
```

Open [the local console](http://127.0.0.1:3001/admin/), enter the code, and set a password for the local `admin` account. Choose **Create application key** to issue a key for `starter`. Save it in your application's secret store. The console displays the secret once and the key expires after 24 hours.

The queue, policy, account and application keys persist when you recreate the container with the same volume. Sign in again after a restart. To reset the local password, run `docker exec spool spoolctl admin reset-password` and use **Forgot password?** on the sign-in page. Completing the reset ends existing admin sessions and leaves application keys valid.

## 3. Publish and process a job

Expand **Publish, receive and acknowledge a message** in the setup assistant to copy the HTTP commands. The data endpoint is `http://127.0.0.1:3000`. Use the queue name `jobs` and namespace `default` with the API key from step 2. When using the .NET client, follow the [.NET SDK guide](dotnet-sdk.md) for client and worker registration. The [HTTP API guide](http-api.md#example-queue-lifecycle) shows the request and response shapes for each step.

Open **Queues → jobs** in the console to inspect the message and its delivery state.

## Network access

Keep the default ports published on the host's loopback interface and use a trusted Docker network. For remote administration over SSH, forward port 3001 to the Docker host and open the same local console URL. To expose the broker or console over a network, configure an [explicit authentication profile](auth-profiles.md) and [HTTPS](configuration.md#network-and-tls). Configure the same profile when upgrading a volume from an explicitly configured installation.
