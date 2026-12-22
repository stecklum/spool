# Spool.Client for .NET

Spool.Client targets .NET 10. Publish binary or typed JSON messages and register scoped handlers with the same API over HTTP, AMQPS or AMQP over secure WebSockets (WSS).

```sh
dotnet add package Spool.Client
```

## Register a worker

Call `AddSpool` in your Generic Host and inject `MessagePublisher` into producers. The registration stays the same when you change transports.

```csharp
builder.Services.AddSpool(builder.Configuration.GetSection("Spool"))
    .AddConsumer<Job, JobHandler>(DeliveryTarget.Queue("jobs"),
        options => options.CredentialName = "jobs");
```

A worker can consume a queue or a topic subscription. Use `DeliveryTarget.Subscription("orders", "audit")` for the latter. The host resolves a fresh async DI scope per delivery. The handler receives its typed payload, delivery attempt, subject, IDs, headers and original message metadata in `MessageContext<T>`.

Use `Spool:ApiKey` for a default application key, `Spool:PublisherApiKey` for the publisher, and `Spool:WorkerApiKeys:<name>` for each named worker. Supply values from a secret store or environment variables such as `Spool__WorkerApiKeys__jobs`. For programmatic credentials, use `UseApiKey`, `UseOAuth2` or `UseCredentials` for the default identity and `UsePublisherCredentials` or `UseConsumerCredentials` for distinct roles.

### Select the transport

| Setting | HTTP | AMQP over TLS | AMQP over WebSockets |
| --- | --- | --- | --- |
| `Spool:Transport` | `Http` or omitted | `Amqp` | `AmqpWebSockets` |
| `Spool:BaseAddress` | `https://spool.example.org` | `amqps://spool.example.org:5671` | `wss://spool.example.org/amqp` |
| `Spool:AmqpControlAddress` | Omit | `https://spool.example.org` | Omit |
| `Spool:Namespace` | Broker namespace | Broker namespace | Broker namespace |

Use HTTPS for deployed HTTP endpoints. HTTP is accepted for loopback IP addresses in local setups. Either AMQP transport requires a trusted certificate and the corresponding [broker endpoint](amqp.md). To use WSS, choose broker and SDK builds that include WebSocket support.

```json
{
  "Spool": {
    "Transport": "AmqpWebSockets",
    "BaseAddress": "wss://spool.example.org/amqp",
    "Namespace": "demo"
  }
}
```

WSS uses the exact path `/amqp` without credentials, query or fragment. The SDK derives the HTTPS data origin from the same host and port. It rejects a separate control address, plaintext `ws://` and redirects. The server must return the exact lowercase `amqp` subprotocol before the SDK starts SASL. Configure the [TLS proxy](amqp.md#amqp-over-secure-websockets) to forward the upgrade and HTTPS data calls to the same broker.

WSS connections use AMQP heartbeats with a 30-second idle timeout. An empty queue keeps its connection. If the proxy stops forwarding traffic, the consumer reconnects with backoff. Recovery can take longer than the idle timeout, especially when an earlier delivery still has an active lease.

The consumer reconnects with backoff after temporary upgrade failures such as HTTP 408, 429 and 5xx. During proxy startup the WebSocket upgrade can also return HTTP 403 before SASL. The consumer retries this response up to six times with exponential backoff and jitter, about 12 seconds of delay for consecutive 403s. Other temporary failures do not reset this limit. A verified AMQP connection to the matching control endpoint restores the retry budget, even on an empty queue.

A seventh 403 before successful verification stops the consumer with a `SpoolProtocolException` and outcome `ReadFailed`. HTTP 401 and 404 still fail immediately. Check the exception's `StatusCode`, the proxy route, its TLS forwarding header and the broker's trusted proxies. The retry allowance applies only to consumer upgrades. TLS validation and SASL authentication remain mandatory. A failed upgrade leaves a publish at `NotSubmitted`.

Both AMQP transports use the HTTP **data** listener for receipt reads and confirmed settlements with the same role credentials and resource permissions. Forward `Spool-Amqp-Instance` through any reverse proxy on that endpoint. The SDK verifies that both endpoints support the required capability and agree on the broker instance, namespace and application before the first transfer on a link.

### Run the example

Provision `demo/jobs` using the [standalone setup](auth-profiles.md#standalone-setup). Provide `Spool__PublisherApiKey` and `Spool__WorkerApiKeys__jobs` with publish and consume permission respectively. For the AMQP profiles enable the selected endpoint and use a certificate trusted by the host. The [example](../sdk/dotnet/examples/Worker) uses one publisher and handler, with the transport selected by its configuration file.

```sh
dotnet run --project sdk/dotnet/examples/Worker -- http
dotnet run --project sdk/dotnet/examples/Worker -- amqp
dotnet run --project sdk/dotnet/examples/Worker -- wss
```

Each run publishes a demo job, prints its receipt and confirms that the handler processed that job. Override the endpoint or namespace with `Spool__BaseAddress` and `Spool__Namespace`. Set `Spool__AmqpControlAddress` only for the `amqp` profile.

## Publishing and retry

`MessagePublisher.PublishJsonAsync<T>` serializes typed values with .NET JSON web defaults. To supply bytes or use your own serialization, call `PublishAsync` with the content type and payload. `PublishOptions` carries headers, a correlation ID, an ordering key, a deduplication key, a TTL and an optional first delivery time. Set `PublishOptions.DeduplicationKey` for deduplication. The reserved `spool-deduplication-key` header is rejected on all transports, regardless of letter case.

Use the same `PublishOptions.OrderingKey` for related events over HTTP or AMQP. SPOOL [leases events for that key in order](messaging.md#ordering-in-queues-and-subscriptions) within each queue or matching subscription. Handlers can read `context.OrderingKey` without any extra registration.

```csharp
var orders = PublishTarget.Topic("orders");
var options = new PublishOptions { OrderingKey = "order:42" };
await publisher.PublishJsonAsync(orders, "orders.created", new { OrderId = 42 }, options);
await publisher.PublishJsonAsync(orders, "orders.paid", new { OrderId = 42 }, options);
```

A successful publish returns a `PublishReceipt` with the actual outcome, the original message ID and accepted time, and the number of deliveries created for that message. A topic with no matching subscription rejects the publish. AMQP persists its receipt in the same transaction as the message and deliveries. After wire acceptance, the SDK retrieves the receipt through the authenticated control endpoint. The publishing identity can read the receipt for five minutes while it has access to the target.

The SDK snapshots the envelope for retries. A submitted publish without a definitive result has an `Unknown` outcome. On AMQP the SDK can make up to three transfer attempts within 20 seconds when a deduplication key makes retry safe. After acceptance, retry is limited to reading the receipt. `SpoolPublishReceiptUnavailableException` carries `Outcome = Accepted` and a `ReceiptId`. After the control endpoint recovers, call `MessagePublisher.RecoverPublishReceiptAsync(receiptId)` within the five-minute retention window with the same publishing identity. The SDK reads the stored receipt over HTTP, including after a broker restart on the same database. Recovery also works for messages published without a deduplication key. After cancellation, `SpoolOperationCanceledException` reports `Accepted` with a `ReceiptId` when the AMQP acceptance was already confirmed and `Unknown` when a submitted transfer still had no confirmed outcome. For caller-initiated retry, keep the target, key, payload bytes and metadata together, for example in an outbox entry.

The same publish schedules a delivery on all transports. Set the timestamp once for a logical job and keep it when retrying the publish.

```csharp
var sendAt = DateTimeOffset.UtcNow.AddHours(1);
await publisher.PublishJsonAsync(
    PublishTarget.Queue("jobs"), "reports.requested", new ReportRequested(reportId),
    new PublishOptions
    {
        ScheduledAt = sendAt,
        TimeToLive = TimeSpan.FromMinutes(30),
        DeduplicationKey = reportId
    });
```

The broker accepts the job now and can deliver it at or after `sendAt`. The 30-minute TTL starts at `sendAt`. Use a broker version that supports scheduled delivery before setting `ScheduledAt`.

## Handler processing and settlement

Implement `IMessageHandler<T>` with a JSON payload type or use `IMessageHandler<ReadOnlyMemory<byte>>` to receive original bytes through the same registration. By default, a successful handler completes its lease. An exception abandons the lease when time remains, and the broker applies its retry and dead-letter policy. JSON decoding failures follow this same policy before the handler runs.

For a permanent error, reject the delivery while the handler owns the lease. For example, a job with an empty ID will still be invalid on the next attempt.

```csharp
public async Task HandleAsync(MessageContext<Job> context, CancellationToken ct)
{
    if (context.Payload.Id == Guid.Empty)
    {
        await context.DeadLetterAsync(ct);
        return;
    }

    await ProcessJobAsync(context.Payload, ct);
}
```

Use an SDK build that exposes `DeadLetterAsync` and upgrade the broker to support the [dead-letter endpoint](http-api.md) before enabling this path. All transports use the same handler. The call waits for the broker to commit `consumer_rejected` for this queue or subscription. Other subscriptions continue independently.

Return after confirmation. Repeated or concurrent calls share the first call's cancellation token and result. Once rejection is requested, the SDK skips automatic completion and abandonment, even if the handler throws. If confirmation is lost, the call fails and the broker recovers any remaining lease. Design side effects to tolerate redelivery.

| `ConsumerOptions` | HTTP default | AMQP (TLS or WSS) |
| --- | --- | --- |
| `MaxConcurrency` | 4, range 1–16 | One delivery per hosted consumer |
| `LongPollWait` | 10 seconds, range 0–30 seconds | AMQP link credit drives delivery |
| `LeaseRenewalInterval` | 10 seconds | Zero with a 30-second broker lease |
| `SettlementBuffer` | 1 second | 1 second by default, maximum 4 seconds |
| `MaxProcessingDuration` | 2 minutes | At most 25 seconds |
| `DrainTimeout` | 45 seconds | Active work drains within its lease and processing deadline |

An incompatible AMQP option fails at registration. For longer jobs, hand off work durably before returning from the handler. AMQP uses authenticated HTTP settlement to confirm the broker outcome before retiring an in-flight transfer. Each hosted consumer uses one receiver link. A publisher reuses a connection and up to four target links. Link pairing, receipt reads and settlements also consume HTTP request budget. Broker quotas apply per application identity.

The SDK backs off after transient receive or credential-provider failures and drains active handlers on shutdown. Broker authentication and authorization rejections remain terminal. Observe the cancellation token so work can exit at the processing or drain deadline. HTTP long polling retains request latency metrics and keeps idle polls out of distributed traces.

## Authentication

| Provider | Use |
| --- | --- |
| [`ApiKeyCredentialProvider`](../sdk/dotnet/Spool.Client/Authentication/Credentials.cs) | Application key issued by the broker. Suitable for a worker or producer with local SPOOL permissions. |
| [`OAuth2CredentialProvider`](../sdk/dotnet/Spool.Client/Authentication/OAuth2CredentialProvider.cs) | Client credentials against an HTTPS token endpoint. Set `TokenEndpoint`, `ClientId`, exactly one of `ClientSecret` and `ClientAssertionProvider`, and optional `Resource` or `Scope`. |
| Custom `ICredentialProvider` | Return a Bearer value obtained from a separate credential source or identity-provider client. Use this when the provider requires an additional token request field such as `audience`. |

The built-in OAuth2 provider submits form-encoded `grant_type=client_credentials`, the client ID, its configured form secret or JWT assertion, and any configured resource indicator and scope. It expects a Bearer token with a positive `expires_in` no greater than 3,600 seconds. A single refresh runs per provider instance, and concurrent callers reuse its result. The SDK renews on demand before expiry, reserving the smaller of 30 seconds or one-fifth of the lifetime. Credential acquisition, including the assertion callback, has a five-second budget and a short cooldown after failure. Spool independently verifies the access token and enforces the lifetime configured for its listener.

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

## SDK module index

| Module | Responsibility |
| --- | --- |
| [Registration](../sdk/dotnet/Spool.Client/DependencyInjection) | Configuration, credentials and scoped hosted handlers |
| [Publishing](../sdk/dotnet/Spool.Client/Publishing/MessagePublisher.cs) | Binary and typed JSON publishing |
| [Consumption](../sdk/dotnet/Spool.Client/Consumption) | Typed dispatch, lease coordination and graceful shutdown |
| [Models](../sdk/dotnet/Spool.Client/Models) | Targets, messages, receipts and management data |
| [Protocol](../sdk/dotnet/Spool.Client/Protocol) | HTTP, time budgets and wire validation |
| [AMQP](../sdk/dotnet/Spool.Client/Amqp) | AMQPS and WebSocket connections, link lifecycle, capabilities and receipt coordination |
| [Authentication](../sdk/dotnet/Spool.Client/Authentication) | API keys, OAuth2 credentials and token caching |

[SDK conventions](sdk-conventions.md) · [HTTP API](http-api.md) · [AMQP listener](amqp.md)
