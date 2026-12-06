# Spool.Client

**Publish background jobs and process durable deliveries from .NET.**

Spool.Client is the .NET 10 SDK for SPOOL, a self-hosted HTTP message broker for queues and topic subscriptions. Use the typed client to publish binary or JSON messages, reserve deliveries in batches, and complete them after processing. A hosted consumer can manage long polling and lease renewal for you.

```sh
dotnet add package Spool.Client --version 1.0.0-rc.4
```

## Publish, receive and complete

Use the [broker quickstart](https://github.com/stecklum/spool/blob/HEAD/docs/quickstart.md) to create the `demo` namespace, `jobs` queue, and an API key with publish and consume permission. Set `SPOOL_CLIENT_API_KEY` from your secret store. For remote deployments set `SPOOL_BROKER_URL` to the broker's HTTPS origin.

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

The example shows one job moving through the broker. In production, persist and reuse the same deduplication key and content for retries of one logical publish. A replay returns the original receipt with `Existing`. Complete after your side effect succeeds, and make processing idempotent so a redelivery is safe.

## Integrate with your application

| Need | API |
| --- | --- |
| Publish bytes or typed JSON | `MessagePublisher.PublishAsync` or `PublishJsonAsync` |
| Consume from a topic subscription | `DeliveryTarget.Subscription(topic, subscription)` |
| Settle multiple deliveries | `CompleteBatchAsync` with an individual result for each lease |
| Run a background worker | `AddSpool(...).UseApiKey(...).AddConsumer<TMessage, THandler>(target)` |
| Use OAuth2 | `OAuth2CredentialProvider` for standard client credentials, or your own `ICredentialProvider` |
| Provision resources | `SpoolAdministrationClient` with the management origin and its own credential provider |

The SDK exposes typed broker exceptions and a failure outcome. When a submitted write's result is `Unknown`, it may have committed. For a deduplicated publish, retry with the original key and contents. For settlement, allow lease recovery and handle possible redelivery.

[Full SDK guide](https://github.com/stecklum/spool/blob/HEAD/docs/dotnet-sdk.md) · [HTTP API](https://github.com/stecklum/spool/blob/HEAD/docs/http-api.md) · [Broker image](https://hub.docker.com/r/tstecklum/spool)
