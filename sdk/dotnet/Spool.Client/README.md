# Spool.Client

Publish background jobs and process durable deliveries from .NET 10. Use one API for HTTP, AMQPS or AMQP over secure WebSockets.

```sh
dotnet add package Spool.Client
```

Provision a queue and application key with the [broker quickstart](https://github.com/stecklum/spool/blob/HEAD/docs/quickstart.md). Configure `Spool:Namespace`, `Spool:BaseAddress`, and `Spool:ApiKey` for a worker using the default identity. Bring the key from a secret store.

```csharp
builder.Services.AddSpool(builder.Configuration.GetSection("Spool"))
    .AddConsumer<Job, JobHandler>(DeliveryTarget.Queue("jobs"));
```

Implement `IMessageHandler<Job>` and inject `MessagePublisher` where your application publishes jobs.

```csharp
var receipt = await publisher.PublishJsonAsync(PublishTarget.Queue("jobs"), "jobs.requested",
    job, new PublishOptions { DeduplicationKey = job.Id });
```

A publish receipt includes the confirmed message ID and delivery count. By default the hosted consumer completes successful work and handler failures follow the broker's retry policy. With a broker and SDK that support explicit rejection, use `await context.DeadLetterAsync(ct);` and return from the handler to skip retries for a permanently invalid delivery. The call waits for broker confirmation on every transport.

Choose the transport in configuration.

- `Http` uses the HTTP data endpoint and is the default.
- `Amqp` uses an AMQPS origin. Set `Spool:AmqpControlAddress` to the same broker's HTTP data origin.
- `AmqpWebSockets` uses `Spool:BaseAddress=wss://spool.example.org/amqp`. Omit `Spool:AmqpControlAddress`. The SDK uses HTTPS on the same host and port. [Broker and proxy setup](https://github.com/stecklum/spool/blob/HEAD/docs/amqp.md#amqp-over-secure-websockets)

Both AMQP transports use the data API for confirmed receipts and settlements. They support one in-flight delivery per consumer with a maximum processing duration of 25 seconds.

[Configuration and worker example](https://github.com/stecklum/spool/blob/HEAD/docs/dotnet-sdk.md) · [Broker image](https://hub.docker.com/r/tstecklum/spool)
