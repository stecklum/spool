# Spool.Client for .NET

Spool.Client targets .NET 10. Publish binary or typed JSON messages and register scoped handlers with the same API over HTTP or experimental AMQPS. Use [SPOOL HTTP API v1](http-api.md) directly for low-level operations. Follow the [quickstart](quickstart.md) for a runnable queue and application key.

To use the experimental AMQP data listener, install the optional [Spool.Client.Amqp package](../sdk/dotnet/Spool.Client.Amqp/README.md).

## Switch transports by configuration

Applications that use HTTP only need `Spool.Client`. To switch by configuration, reference matching builds of `Spool.Client` and `Spool.Client.Amqp` once and register the optional provider before `AddSpool`. Existing `AddSpool(options => ...)` registrations default to HTTP. The shared AMQP mode requires a broker that advertises the shared-SDK capability. The RC.4 packages and broker predate that capability.

```csharp
services.AddSpoolAmqp();
services.AddSpool(configuration.GetSection("Spool"))
    .UsePublisherApiKey(publisherKey)
    .UseConsumerApiKey("jobs", workerKey)
    .AddConsumer<Job, JobHandler>(DeliveryTarget.Queue("jobs"),
        options => options.CredentialName = "jobs");
```

Inject `MessagePublisher` for `PublishJsonAsync<T>` and byte-oriented `PublishAsync`. Implement `IMessageHandler<T>` once. The host resolves a fresh async DI scope per delivery. Register more named credentials and handlers for additional queues or subscriptions. `UseApiKey`, `UseOAuth2` and `UseCredentials` supply the default identity. `UsePublisherCredentials` and `UseConsumerCredentials` accept custom providers when a role uses OAuth2 or another credential source.

| Setting | HTTP | AMQP |
| --- | --- | --- |
| `Spool:Transport` | `Http` or omitted | `Amqp` |
| `Spool:BaseAddress` | `https://spool.example.org` | `amqps://spool.example.org:5671` |
| `Spool:AmqpControlAddress` | Omit | `https://spool.example.org` |
| `Spool:Namespace` | Same namespace | Same namespace |
| Handler processing budget | 2 minutes by default, with lease renewal | At most 25 seconds, with a 30-second broker lease and no renewal |
| Concurrency per hosted consumer | 4 by default | 1 |

Set both AMQP origins to the same broker instance. The control address is the HTTP **data** listener and uses the same role credentials and resource permissions. Use HTTPS for deployed HTTP endpoints and normal certificate trust for AMQPS. Explicit settings for incompatible consumer concurrency, processing duration, lease renewal, or HTTP polling fail during registration. For longer AMQP jobs, persist the work in a durable job system before returning from the handler. Broker limits remain shared by application identity.

The [shared host example](../sdk/dotnet/examples/SharedTransport) uses one publisher and handler with two configuration files. Provision `demo/jobs`, then provide `Spool__PublisherApiKey` and `Spool__WorkerApiKey` through your local secret mechanism with publish and consume permission respectively. Start a broker from this checkout for the AMQP profile and follow the [AMQP listener setup](amqp.md). Use a trusted certificate for the AMQP hostname in the profile.

```sh
dotnet run --project sdk/dotnet/examples/SharedTransport -- http
dotnet run --project sdk/dotnet/examples/SharedTransport -- amqp
```

Run either command, check the receipt and handler output, then stop it with Ctrl+C before starting the other profile. Use `Spool__BaseAddress`, `Spool__AmqpControlAddress` and `Spool__Namespace` to override the corresponding profile settings.

### Shared AMQP receipts and settlement

- Before a publish transfer or consumer credit, the SDK pairs the AMQP link with the authenticated control endpoint. Capability version, broker instance, namespace and application must match. Forward the `Spool-Amqp-Instance` header if the control endpoint runs behind a reverse proxy. A broker without the capability fails before exchanging messages through the shared API.
- An AMQP publish persists its receipt in the same transaction as the message and deliveries. After receiving AMQP `Accepted`, the SDK reads that receipt to return the actual `Created` or `Existing` outcome and delivery count. The receipt is readable for five minutes by the matching publishing identity with current permission on the target. A topic with no matching subscription rejects the publish.
- The worker completes or abandons its lease through the authenticated control endpoint before retiring the AMQP transfer. An unconfirmed settlement closes the link and leaves any unresolved work to broker recovery. Handler failures count toward the broker's retry and dead-letter policy. A transport switch can pick up existing available work, subject to existing leases and retry delays.
- One publisher reuses a connection and up to four target links. Each hosted consumer has its own receiver link. Receipt reads, settlement and the link pairing check consume HTTP request budget in addition to the data operations. Size, rate and capacity limits remain in effect.
- A submitted publish without a definitive disposition has an `Unknown` outcome. Given a deduplication key, the SDK can make up to three transfer attempts using the same snapshot within a 20-second operation budget. It retries an ambiguous transfer or broker rate-limit rejection. With no deduplication key the SDK makes one transfer attempt. Once the broker accepts it, retry is limited to the receipt read. `SpoolPublishReceiptUnavailableException` means acceptance was confirmed, but the SDK could not read the full receipt. Keep the same target, key, payload bytes and metadata for caller-initiated retry. If the caller cancels an uncertain operation, `SpoolOperationCanceledException.Outcome` remains `Unknown`.
- Consumers resume after transient failures with backoff and drain active handlers at shutdown within their remaining lease and processing budget. Handlers should observe cancellation and make their effects idempotent because work can be delivered again.

Use `SpoolClient` or `SpoolAdministrationClient` for explicit HTTP operations. Use [the low-level AMQP SDK](../sdk/dotnet/Spool.Client.Amqp/README.md) for wire dispositions or RC.4 compatibility. The low-level AMQP publisher reports acceptance and its API has no fan-out receipt.

## SDK module index

| Module | Responsibility |
| --- | --- |
| [`SpoolClient`](../sdk/dotnet/Spool.Client/SpoolClient.cs) | [Publish, receive and settle](#operational-client) |
| [`SpoolAdministrationClient`](../sdk/dotnet/Spool.Client/SpoolAdministrationClient.cs) | [Resource provisioning and key administration](#administration-client) |
| [`Models`](../sdk/dotnet/Spool.Client/Models) | [Targets, messages, credentials, pages and lease handles](#models-and-lease-handles) |
| [`Publishing`](../sdk/dotnet/Spool.Client/Publishing/MessagePublisher.cs) | [Binary and typed JSON helpers](#publishing) |
| [`Authentication`](../sdk/dotnet/Spool.Client/Authentication) | [Credential providers and token caching](#authentication) |
| [`Consumption`](../sdk/dotnet/Spool.Client/Consumption) | [Polling, handlers, renewal and settlement](#consumer-and-lease-coordinator) |
| [`DependencyInjection`](../sdk/dotnet/Spool.Client/DependencyInjection/ServiceCollectionExtensions.cs) | [Service registrations and scoped hosted handlers](#hosted-consumer) |
| [`Protocol`](../sdk/dotnet/Spool.Client/Protocol) | [HTTP, time budgets and wire validation](#transport-and-wire-validation) |
| [`Exceptions`](../sdk/dotnet/Spool.Client/Exceptions/SpoolExceptions.cs) | [Failure outcomes, typed errors and retries](#failures-and-retry) |

## Operational client

`ISpoolClient` represents one namespace. Construct `SpoolClient` with an HTTPS broker root and an `ICredentialProvider`. HTTP is accepted for loopback IP addresses for development. Supply the origin as the base address, for example `https://spool.example.org`. The client appends `/v1` and namespace paths. Use a long-lived client and credential provider so connections and cached credentials can be reused.

| Method | Use |
| --- | --- |
| `PublishAsync` | Send a validated `PublishMessage` and return a `PublishReceipt`. |
| `ReceiveAsync` | Reserve 1–16 queue or subscription deliveries. Set `ReceiveOptions.Wait` to up to 30 seconds. An empty list means no delivery was reserved. |
| `CompleteAsync` | Commit a successful delivery and release the lease. |
| `AbandonAsync` | End the lease and let the broker decide retry or dead letter. |
| `RenewAsync` | Obtain a handle with the confirmed expiry. Use the returned handle for subsequent settlement. |
| `CompleteBatchAsync` | Settle 1–16 distinct deliveries from the same broker and namespace. Read every result for `Completed` or `LeaseLost`. |

For a queue use `DeliveryTarget.Queue("jobs")`. For a topic consumer use `DeliveryTarget.Subscription("orders", "audit")`. The receive response exposes the original publish target in the message and the consumption target on the delivery.

## Administration client

`ISpoolAdministrationClient` and `SpoolAdministrationClient` use a separate origin and credential provider in the [federated profile](auth-profiles.md#federated-setup). Supply an `ICredentialProvider` that obtains a token for the management audience. Spool checks the assigned permission for each request.

```csharp
var managementCredentials = new OAuth2CredentialProvider(new OAuth2Options
{
    TokenEndpoint = new Uri("https://id.example.net/oauth/token"),
    ClientId = "spool-provisioner",
    Resource = new Uri("https://spool-ops.example.net"),
    ClientAssertionProvider = SignManagementAssertionAsync
});
var admin = new SpoolAdministrationClient(
    new Uri("https://spool-ops.example.net"), managementCredentials);
await admin.CreateQueueAsync("demo", "jobs");
```

`SignManagementAssertionAsync` is a `Func<CancellationToken, ValueTask<string>>` provided by your signing integration. Generate a fresh signed JWT for each callback with the configured client ID and the token endpoint as its audience. The `Resource` value instead identifies the management API for the access token being requested. [JWT bearer client authentication](https://www.rfc-editor.org/rfc/rfc7523) · [Resource indicators](https://www.rfc-editor.org/rfc/rfc8707)

`PageOptions.After` accepts the previous page's `NextAfter`. The default page size is 50. The management API lists and creates queues, topics and subscriptions. Use `spoolctl` for namespace provisioning and application key lifecycle. [Management endpoints](http-api.md#administration-endpoints)

## Models and lease handles

- [`Targets.cs`](../sdk/dotnet/Spool.Client/Models/Targets.cs) exposes queue and topic publish targets and queue and subscription delivery targets. Constructors validate entity names before sending requests.
- [`Messaging.cs`](../sdk/dotnet/Spool.Client/Models/Messaging.cs) contains the original broker message, delivery metadata, publish receipts and settlement results. Use the decimal IDs as strings. Accepted times and lease expiries are `DateTimeOffset` values.
- [`Administration.cs`](../sdk/dotnet/Spool.Client/Models/Administration.cs) defines named resources, subscription filters, cursors, and API-key metadata and issuance results.
- [`BrokerValue.cs`](../sdk/dotnet/Spool.Client/Models/BrokerValue.cs) is internal. It validates addresses, names, IDs, pagination cursors, times and credential shapes at the SDK boundary.

Keep the `LeaseHandle` with its delivery and use it with the original broker and namespace. The token is internal and redacted in debugger views and `ToString()`. The handle tracks the remaining window using both UTC expiry and monotonic elapsed time. A backward wall-clock adjustment cannot extend the confirmed window. A batch uses its shortest remaining lease. If its budget is exhausted locally the SDK fails before submitting the request.

## Publishing

`MessagePublisher.PublishAsync` accepts bytes and a content type. `PublishJsonAsync<T>` serializes typed payloads using .NET's JSON web defaults. To customize serialization, serialize the value first and pass the resulting bytes to `PublishAsync`. `PublishOptions` carries headers, a correlation ID, a deduplication key and a TTL.

Use a stable deduplication key to identify one business operation across retry and restart. For example, an outbox entry can preserve the original event, target and key together. The SDK serializes each publish body before its first HTTP attempt and reuses those bytes for retries. A later caller-initiated retry should also preserve the same metadata and payload. The [README example](../README.md#publish-and-receive-from-net) shows a complete single-message exchange.

## Authentication

| Provider | Use |
| --- | --- |
| [`ApiKeyCredentialProvider`](../sdk/dotnet/Spool.Client/Authentication/Credentials.cs) | Application key issued by the broker. Suitable for a worker or producer with local SPOOL permissions. |
| [`OAuth2CredentialProvider`](../sdk/dotnet/Spool.Client/Authentication/OAuth2CredentialProvider.cs) | Client credentials against an HTTPS token endpoint. Set `TokenEndpoint`, `ClientId`, exactly one of `ClientSecret` and `ClientAssertionProvider`, and optional `Resource` or `Scope`. |
| Custom `ICredentialProvider` | Return a Bearer value obtained from a separate credential source or identity-provider client. Use this when the provider requires an additional token request field such as `audience`. |

The built-in OAuth2 provider submits form-encoded `grant_type=client_credentials`, the client ID, its configured form secret or JWT assertion, and any configured resource indicator and scope. It expects a Bearer token with a positive `expires_in` no greater than 3,600 seconds. A single refresh runs per provider instance, and concurrent callers reuse its result. The SDK renews on demand before expiry, reserving the smaller of 30 seconds or one-fifth of the lifetime. Credential acquisition, including the assertion callback, has a five-second budget and a short cooldown after failure. Spool independently verifies the access token and enforces the lifetime configured for its listener.

## Consumer and lease coordinator

[`MessageConsumer`](../sdk/dotnet/Spool.Client/Consumption/MessageConsumer.cs) reads one bounded batch at a time and runs up to the configured number of handlers concurrently. `RunAsync<T>` deserializes a JSON payload. `RunRawAsync` supplies the original bytes. [`ConsumerModels.cs`](../sdk/dotnet/Spool.Client/Consumption/ConsumerModels.cs) defines the handler contract, options and `MessageContext<T>`, which includes delivery attempt, subject, IDs, headers and the typed payload.

[`LeaseCoordinator`](../sdk/dotnet/Spool.Client/Consumption/LeaseCoordinator.cs) renews while a handler is still running and usable lease time remains. Successful handlers complete their leases, and failed handlers abandon when settlement remains possible. An uncertain renewal or settlement can leave a delivery to normal broker recovery. The coordinator waits for an in-flight renewal before settling and bounds each renewal or settlement by the lease and its operation budget. Handlers should observe the cancellation token and apply business effects idempotently.

| `ConsumerOptions` | Default | Effect |
| --- | --- | --- |
| `MaxConcurrency` | 4 | Batch size and maximum concurrent handlers per consumer run. Range 1–16. |
| `LongPollWait` | 10 seconds | Maximum broker wait when no work is available. Range 0–30 seconds. |
| `LeaseRenewalInterval` | 10 seconds | Requested renewal interval. The coordinator can renew sooner as usable time shrinks. |
| `SettlementBuffer` | 1 second | Time reserved before the lease ends. Must be positive and less than 30 seconds. |
| `MaxProcessingDuration` | 2 minutes | Cancellation deadline for one handler. |
| `DrainTimeout` | 45 seconds | Time after stop is requested before canceling active work. |

Temporary receive failures use backoff instead of a tight polling loop. When asked to stop, the consumer stops starting receives and drains the current exchange and batch. On drain timeout it signals cancellation. A handler that ignores cancellation can extend shutdown until it exits.

Receive calls with a positive wait use a separate HTTP client without automatic HTTP tracing or trace propagation. This keeps the idle poll out of distributed traces. HTTP metrics still measure the full exchange. Receive warnings report the elapsed time, timeout flag and available HTTP or transport classification. The broker traces storage work and delivery or error outcomes separately.

## Hosted consumer

Use the following in a .NET Generic Host project with `Microsoft.Extensions.Hosting`. The payload type matches the JSON message published by the main README.

```csharp
using Microsoft.Extensions.Hosting;
using Spool.Client;

var builder = Host.CreateApplicationBuilder(args);
var apiKey = Environment.GetEnvironmentVariable("SPOOL_CLIENT_API_KEY")
    ?? throw new InvalidOperationException("Set SPOOL_CLIENT_API_KEY.");

builder.Services.AddSpool(options =>
{
    options.BaseAddress = new Uri(
        Environment.GetEnvironmentVariable("SPOOL_BROKER_URL") ?? "http://127.0.0.1:3000");
    options.Namespace = "demo";
})
.UseApiKey(apiKey)
.AddConsumer<ReportJob, ReportHandler>(DeliveryTarget.Queue("jobs"));

await builder.Build().RunAsync();

public sealed record ReportJob(string JobId);

public sealed class ReportHandler : IMessageHandler<ReportJob>
{
    public Task HandleAsync(MessageContext<ReportJob> message, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        Console.WriteLine($"Processing report {message.Payload.JobId}");
        return Task.CompletedTask;
    }
}
```

`AddSpool` registers the operational client, publisher and selected credential provider as singletons. `AddConsumer` registers a hosted service and resolves its handler in a fresh async DI scope per delivery. Choose `UseApiKey`, `UseOAuth2` or `UseCredentials` for the operational client. When an application needs both clients, add `UseAdministration(managementAddress, managementCredentials)` to the builder.

## Transport and wire validation

- [`HttpResources`](../sdk/dotnet/Spool.Client/Protocol/HttpResources.cs) creates separate named `HttpClient` instances for the broker and token endpoint. Default handlers disable redirects, cookies and environment proxies and bound connections per server. Credentials are sent per request.
- [`SpoolHttpTransport`](../sdk/dotnet/Spool.Client/Protocol/SpoolHttpTransport.cs) shares a single budget across credential acquisition, sends, parsing and retries. Standard calls allow 15 seconds. Receive allows its configured wait plus 15 seconds. Settlement allows up to five seconds and is clipped by lease validity.
- [`Wire`](../sdk/dotnet/Spool.Client/Protocol/Wire.cs) uses internal JSON DTOs and verifies response data including identifiers, timestamps, requested targets and ordered settlement results. The client rejects duplicated delivery IDs in a receive.
- [`BrokerErrorResponse`](../sdk/dotnet/Spool.Client/Protocol/BrokerErrorResponse.cs) maps recognized status/code pairs to typed errors. Unrecognized or intermediary error responses retain the HTTP status with a generic code. [`RetryPolicy`](../sdk/dotnet/Spool.Client/Protocol/RetryPolicy.cs) classifies temporary errors and computes jittered backoff within the remaining budget.

Request JSON is limited to 512 KiB, successful response bodies to 8 MiB, broker error bodies to 16 KiB, and token response bodies to 64 KiB.

## Failures and retry

| `SpoolFailureOutcome` | Meaning | Caller action |
| --- | --- | --- |
| `NotSubmitted` | The SDK determined it did not send the operation. | Correct the local issue or retry within the operation's rules. |
| `Rejected` | The broker gave a recognized rejection. | Inspect the status and code. |
| `Unknown` | A submitted mutation may have succeeded. | Replay a deduplicated publish identically. Let receive and settlement recover through leases and idempotent handlers. |
| `ReadFailed` | A read failed without a broker result. | Retry if appropriate. |

The low-level transport allows up to three attempts for reads and deduplicated publishes on temporary transport failures or HTTP 500, 502, 503 or 504. Non-consumer operations can retry recognized broker 429s within budget. Low-level receive and settlement leave retry decisions to the calling layer. The hosted consumer can retry a recognized settlement rate rejection when enough lease time remains. An earlier unknown outcome remains unknown across subsequent failures.

Use `SpoolApiException.ErrorCode` for broker errors and handle specific exceptions for authentication, permissions, deduplication conflicts, lease loss and throttling. Caller cancellation can raise `SpoolOperationCanceledException` with an outcome. Treat a canceled submitted write as potentially committed.
