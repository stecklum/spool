# Spool.Client

Publish background jobs and process durable deliveries from .NET 10. Use one API for HTTP or experimental AMQPS.

```sh
dotnet add package Spool.Client --version 1.0.0-rc.5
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

A publish receipt includes the confirmed message ID and delivery count. The hosted consumer completes the delivery when the handler returns successfully. Handler failures follow the broker's retry and dead-letter policy.

Set `Spool:Transport` to `Amqp` to use an AMQPS origin and configure `Spool:AmqpControlAddress` with the same broker's HTTP data origin. The SDK uses the control endpoint for confirmed receipts and settlements. AMQP requires an enabled TLS listener and supports one in-flight delivery per consumer with a maximum processing duration of 25 seconds.

[Configuration and worker example](https://github.com/stecklum/spool/blob/HEAD/docs/dotnet-sdk.md) · [Broker image](https://hub.docker.com/r/tstecklum/spool)
