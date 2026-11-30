# Spool.Client

Typed .NET 10 client for the SPOOL message broker's `/v1` HTTP API.

```sh
dotnet add package Spool.Client --version 1.0.0-rc.1
```

## Connect and publish

Create a namespace, a queue named `jobs`, and an application key with publish and consume permissions. Use the broker's HTTPS endpoint for deployed applications. `OAuth2CredentialProvider` supports the client credentials flow. Implement `ICredentialProvider` to supply an access token from another source. Use the bootstrap token with `SpoolAdministrationClient`.

```csharp
using Spool.Client;

var address = new Uri("https://spool.example.org");
var apiKey = Environment.GetEnvironmentVariable("SPOOL_CLIENT_API_KEY")
    ?? throw new InvalidOperationException("Set SPOOL_CLIENT_API_KEY.");
var client = new SpoolClient(address, "demo", new ApiKeyCredentialProvider(apiKey));
var publisher = new MessagePublisher(client);

var receipt = await publisher.PublishJsonAsync(
    PublishTarget.Queue("jobs"), "jobs.requested", new { jobId = "sample-job" },
    new PublishOptions { DeduplicationKey = "sample-job", TimeToLive = TimeSpan.FromMinutes(5) });
```

The first publish returns `Created`. Repeating it with the same deduplication key and identical content returns `Existing` with the original message ID. Use `PublishAsync` with an explicit content type for binary messages.

## Receive and settle deliveries

```csharp
var batch = await client.ReceiveAsync(
    DeliveryTarget.Queue("jobs"), new ReceiveOptions { Wait = TimeSpan.FromSeconds(30) });
foreach (var delivery in batch)
{
    // Apply idempotent business effects before settling the delivery.
    await client.CompleteAsync(delivery.Lease);
}
```

Receive may return an empty batch. A failed operation or an expired lease can cause redelivery. Use a transactional inbox or a stable business idempotency key for side effects. `RenewAsync` extends a valid lease, and `AbandonAsync` makes a delivery eligible for retry. Use `DeliveryTarget.Subscription(topic, subscription)` for topic subscriptions.

Register `services.AddSpool(options => …).UseApiKey(apiKey).AddConsumer<TMessage, THandler>(target)` to run a consumer as a hosted service. Implement `IMessageHandler<TMessage>` for your processing logic. The service completes deliveries after successful handling, renews active leases, and drains in-flight work during shutdown within its configured budget.

## Errors and retries

| Error | Meaning and response |
| --- | --- |
| `SpoolAuthenticationException` (401) | Check the credential, expiration, and key revocation. |
| `SpoolForbiddenException` (403) | Check the namespace, application identity, and target permissions. |
| `SpoolDeduplicationConflictException` (409) | The same key was used with different content. Compare with the original publish. |
| `SpoolLeaseLostException` (409) or `SpoolLeaseExpiredException` | The delivery can be assigned again. Make processing safe to repeat. |
| `SpoolRateLimitedException` (429) | Honor `RetryAfter` when the broker supplies it. |
| `SpoolTransportException`, `SpoolProtocolException`, `SpoolOperationCanceledException` | Inspect `Outcome`. `Unknown` can follow a successful commit if the response was lost. Retry a deduplicated publish with the same key and identical content. |

The SDK budgets the requested receive wait plus 15 seconds for the exchange. Allow enough time for a 30-second long poll in each proxy, for example 60 seconds.

[Repository and broker documentation](https://github.com/stecklum/spool)
