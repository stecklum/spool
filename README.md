# SPOOL

**Persistent messaging for the applications you already run.**

SPOOL keeps background jobs and application events in a durable queue while your workers are busy, offline, or being redeployed. Run the broker in a single container and use the same typed .NET API over HTTP, AMQPS or AMQP 1.0 over secure WebSockets.

[Quickstart](docs/quickstart.md) · [Broker console](docs/admin.md) · [Documentation](docs/README.md) · [Docker Hub](https://hub.docker.com/r/tstecklum/spool) · [NuGet](https://www.nuget.org/packages/Spool.Client)

## What can you build?

| Use case | How SPOOL helps |
| --- | --- |
| **Move slow work out of a request** | Put report generation, imports, or notifications on a queue. Workers reserve jobs and acknowledge them after processing. |
| **Send an event to multiple services** | Publish once to a topic. Each matching subscription receives its own delivery and tracks its own progress. |
| **Keep related events in order** | Set an [ordering key](docs/messaging.md#ordering-in-queues-and-subscriptions) per order or account. Each queue or subscription leases one event at a time for that key. Other keys can run concurrently. |
| **Give each worker its own recovery window** | Set retry delays and attempt limits per queue or subscription. Preview the waits before saving. [Retry policies](docs/messaging.md#retry-policies) |
| **Pause consumers during maintenance** | Pause a queue or subscription while publishers continue. Scheduled deliveries, retry waits, and TTL resume with their remaining time. [Delivery pause](docs/messaging.md#pause-delivery) |
| **Retry when a response goes missing** | Publish again with the same deduplication key and content to recover the original receipt. |
| **Deliver to an existing HTTP service** | Bind a queue or subscription to the built-in webhook worker. The receiver gets the original payload and a stable idempotency key. |

SPOOL uses SQLite WAL on a persistent volume. It commits messages and their deliveries before acknowledging a publish. Expired leases and failed attempts make deliveries eligible for retry, and terminal failures are available for inspection as dead letters. Consumers should apply side effects idempotently.

## Start with one queue

Start SPOOL with Docker and a fresh volume. SPOOL creates the first queue, and the web console guides you through setting an admin password and issuing an application key. Use the [quickstart](docs/quickstart.md) for local setup and the [authentication profiles](docs/auth-profiles.md) for a shared deployment.

The example publishes the broker port to loopback. For remote clients, put an HTTPS reverse proxy or load balancer of your choice in front of the broker. [Deployment and configuration](docs/configuration.md)

Use the [federated profile](docs/auth-profiles.md#federated-setup) to connect an identity provider and expose the web console on a separate management origin.

## Publish and process messages from .NET

```sh
dotnet add package Spool.Client --version 1.0.0
```

Register a worker with your .NET 10 host. Supply the broker origin, namespace and an API key through the `Spool` configuration section.

```csharp
builder.Services.AddSpool(builder.Configuration.GetSection("Spool"))
    .AddConsumer<ReportRequested, ReportHandler>(DeliveryTarget.Queue("jobs"));
```

Inject `MessagePublisher` to send a job. The SDK deserializes the payload for your `IMessageHandler<ReportRequested>` and confirms the delivery after the handler succeeds.

```csharp
var receipt = await publisher.PublishJsonAsync(
    PublishTarget.Queue("jobs"), "reports.requested", new ReportRequested(reportId),
    new PublishOptions { DeduplicationKey = reportId });
```

Choose the transport in configuration. With broker and SDK builds that include [AMQP over WebSockets](docs/amqp.md#amqp-over-secure-websockets), workers can share the data API's TLS endpoint on port 443. A topic publish returns the number of deliveries confirmed by the broker. [Runnable example and configuration](docs/dotnet-sdk.md) · [HTTP API](docs/http-api.md) · [AMQP](docs/amqp.md)

## See your broker in action

Open the [broker console](docs/admin.md) to watch throughput and backlog, follow a topic message into its subscriptions, or inspect and redrive a dead letter. Open [delivery history](docs/admin.md#delivery-history) to see which worker took a job, why it retried and when it completed. Administrators can manage resources, API keys and configuration revisions from the same container. Sign in through the identity provider configured for the federated profile.

## Run and operate SPOOL

| Artifact | Platform |
| --- | --- |
| `tstecklum/spool` | Linux containers on amd64 and arm64 |
| `Spool.Client` | .NET 10 |

Run one broker per SQLite database. To clean up completed history, opt into [automatic retention](docs/operations.md#automatic-cleanup) per namespace. Configure application permissions per namespace with API keys or OAuth2 access tokens. Use the health endpoints to probe the process and storage, and enable OpenTelemetry exports if you operate a compatible backend. [Authentication and authorization](docs/security.md) · [Operations](docs/operations.md) · [Architecture and module index](docs/README.md)

[Release versions and image digests](https://github.com/stecklum/spool/releases) · [MIT license](LICENSE)

[Contributing](CONTRIBUTING.md) · [Code of conduct](CODE_OF_CONDUCT.md) · [Report a vulnerability](SECURITY.md) · [Accessibility](ACCESSIBILITY.md)
