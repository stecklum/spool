# SPOOL

**Persistent messaging for the applications you already run.**

SPOOL keeps background jobs and application events in a durable queue while your workers are busy, offline, or being redeployed. Run the broker in a single container, publish over HTTP, and process deliveries with a typed .NET client.

[Quickstart](docs/quickstart.md) · [Broker console](docs/admin.md) · [Documentation](docs/README.md) · [Docker Hub](https://hub.docker.com/r/tstecklum/spool) · [NuGet](https://www.nuget.org/packages/Spool.Client)

## What can you build?

| Use case | How SPOOL helps |
| --- | --- |
| **Move slow work out of a request** | Put report generation, imports, or notifications on a queue. Workers reserve jobs and acknowledge them after processing. |
| **Send an event to multiple services** | Publish once to a topic. Each matching subscription receives its own delivery and tracks its own progress. |
| **Retry when a response goes missing** | Publish again with the same deduplication key and content to recover the original receipt. |
| **Deliver to an existing HTTP service** | Bind a queue or subscription to the built-in webhook worker. The receiver gets the original payload and a stable idempotency key. |

SPOOL uses SQLite WAL on a persistent volume. It commits messages and their deliveries before acknowledging a publish. Expired leases and failed attempts make deliveries eligible for retry, and terminal failures are available for inspection as dead letters. Consumers should apply side effects idempotently.

## Start with one queue

The [quickstart](docs/quickstart.md) runs SPOOL in the standalone profile with a persistent volume. Use `spoolctl` to provision `demo/jobs` over a private Unix socket and issue an expiring application key. Point the container at your profile configuration with `SPOOL_AUTH_CONFIG=/etc/spool/auth.toml`.

The example publishes the broker port to loopback. For remote clients, put an HTTPS reverse proxy or load balancer of your choice in front of the broker. [Deployment and configuration](docs/configuration.md)

Use the [federated profile](docs/auth-profiles.md#federated-setup) to connect an identity provider and expose the web console on a separate management origin.

## Publish and receive from .NET

Install the prerelease in a .NET 10 project.

```sh
dotnet add package Spool.Client --version 1.0.0-rc.4
```

With the quickstart queue and `SPOOL_CLIENT_API_KEY` set, this example publishes a job, receives it, and completes its lease. It uses a fresh key for each run. A real producer should persist and reuse the same key when retrying the same business request.

```csharp
using System.Text;
using Spool.Client;

var client = new SpoolClient(
    new Uri(Environment.GetEnvironmentVariable("SPOOL_BROKER_URL") ?? "http://127.0.0.1:3000"),
    "demo",
    new ApiKeyCredentialProvider(
        Environment.GetEnvironmentVariable("SPOOL_CLIENT_API_KEY")
        ?? throw new InvalidOperationException("Set SPOOL_CLIENT_API_KEY.")));

var jobId = Guid.NewGuid().ToString("N");
var publisher = new MessagePublisher(client);
var receipt = await publisher.PublishJsonAsync(
    PublishTarget.Queue("jobs"), "reports.requested", new { jobId },
    new PublishOptions { DeduplicationKey = jobId });

Console.WriteLine($"Published {receipt.MessageId}: {receipt.Outcome}");
var batch = await client.ReceiveAsync(
    DeliveryTarget.Queue("jobs"), new ReceiveOptions { Wait = TimeSpan.FromSeconds(5) });

foreach (var delivery in batch)
{
    Console.WriteLine(Encoding.UTF8.GetString(delivery.Message.Payload.Span));
    await client.CompleteAsync(delivery.Lease);
}
```

For a long-running worker, the SDK offers typed handlers, automatic lease renewal, and a hosted consumer for .NET dependency injection. Other languages can use the [HTTP API](docs/http-api.md). [SDK guide](docs/dotnet-sdk.md)

[Experimental AMQP 1.0](docs/amqp.md) adds an opt-in TLS listener for AMQP clients using the same queues and application permissions.

## See your broker in action

Open the [broker console](docs/admin.md) to watch throughput and backlog, follow a topic message into its subscriptions, or inspect and redrive a dead letter. Administrators can manage resources, API keys and configuration revisions from the same container. Sign in through the identity provider configured for the federated profile.

## Run and operate SPOOL

| Artifact | Platform |
| --- | --- |
| `tstecklum/spool` | Linux containers on amd64 and arm64 |
| `Spool.Client` | .NET 10 |

Run one broker per SQLite database. Configure application permissions per namespace with API keys or OAuth2 access tokens. Use the health endpoints to probe the process and storage, and enable OpenTelemetry exports if you operate a compatible backend. [Authentication and authorization](docs/security.md) · [Operations](docs/operations.md) · [Architecture and module index](docs/README.md)

[Release versions and image digests](https://github.com/stecklum/spool/releases) · [MIT license](LICENSE)

[Contributing](CONTRIBUTING.md) · [Code of conduct](CODE_OF_CONDUCT.md) · [Report a vulnerability](SECURITY.md) · [Accessibility](ACCESSIBILITY.md)
