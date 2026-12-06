# Spool.Client.Amqp

Publish and consume SPOOL messages over AMQP 1.0 with a typed .NET client. This experimental package targets .NET 10 and shares the message models and credential providers from `Spool.Client`.

```sh
dotnet add package Spool.Client.Amqp --version 1.0.0-rc.4
```

[Enable the broker's AMQP listener](https://github.com/stecklum/spool/blob/master/docs/amqp.md), create the `jobs` queue, and grant the two applications publish and consume access. Use an `amqps://` origin with a certificate trusted by your application. SPOOL derives the namespace from the credential.

For typed handlers, a common registration and full publish receipts, see the [shared .NET transport API](https://github.com/stecklum/spool/blob/master/docs/dotnet-sdk.md#switch-transports-by-configuration). It requires a broker with the shared-SDK AMQP capability. The low-level API below also works with RC.4.

## Publish

Set `SPOOL_AMQP_URL` to an origin such as `amqps://broker.example.net:5671` and supply the producer's API key in `SPOOL_PUBLISHER_KEY`.

```csharp
using Spool.Client;
using Spool.Client.Amqp;

await using var publisher = new SpoolAmqpPublisher(
    new Uri(Environment.GetEnvironmentVariable("SPOOL_AMQP_URL")!),
    new ApiKeyCredentialProvider(Environment.GetEnvironmentVariable("SPOOL_PUBLISHER_KEY")!));

await publisher.PublishAsync(new PublishMessage
{
    Target = PublishTarget.Queue("jobs"),
    Subject = "report.requested",
    ContentType = "text/plain",
    Payload = "weekly"u8.ToArray(),
    DeduplicationKey = "weekly-report-2026-49"
});
```

Keep one publisher per producer to reuse the connection. Publish succeeds on the broker's AMQP `Accepted` disposition. AMQP publishes return no HTTP receipt. On an `Unknown` outcome, the broker may already have stored the message. The SDK never replays automatically. To retry, reuse the same deduplication key and message contents.

## Consume

Use a separate application with consume access. Pass a cancellation token from your worker's shutdown path to stop the receiver.

```csharp
using System.Text;
using Spool.Client;
using Spool.Client.Amqp;

var consumer = new SpoolAmqpConsumer(
    new Uri(Environment.GetEnvironmentVariable("SPOOL_AMQP_URL")!),
    new ApiKeyCredentialProvider(Environment.GetEnvironmentVariable("SPOOL_WORKER_KEY")!),
    DeliveryTarget.Queue("jobs"));

await consumer.RunAsync((delivery, cancellation) =>
{
    cancellation.ThrowIfCancellationRequested();
    Console.WriteLine(Encoding.UTF8.GetString(delivery.Payload.Span));
    return ValueTask.FromResult(SpoolAmqpDisposition.Accept);
});
```

For topics, publish with `PublishTarget.Topic("events")` and consume with `DeliveryTarget.Subscription("events", "audit")`. Return `Accept` to complete, `Reject` to apply the broker's retry and dead-letter policy, or `Release` to return the delivery without counting the attempt. The consumer handles one delivery at a time and reconnects on transient link failures. Honor the 25-second handler cancellation budget and make side effects idempotent. A connection loss before settlement commits may redeliver the message.

To authenticate with OAuth2, supply an `ICredentialProvider` that obtains a token for the broker's data audience. The client requests a credential when opening each connection. Use the existing HTTP interface for administration.
