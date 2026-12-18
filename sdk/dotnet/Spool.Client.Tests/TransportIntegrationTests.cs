using System.Net.Security;
using System.Security.Cryptography.X509Certificates;
using System.Threading.Channels;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Spool.Client.Amqp;
using Spool.Client.Protocol;
using AmqpFactory = Amqp.ConnectionFactory;
using static Spool.Client.Tests.TestSupport;

namespace Spool.Client.Tests;

public sealed partial class BrokerIntegrationTests
{
    [ContainerFact]
    [Trait("Category", "Container")]
    public async Task Packaged_sdk_exchanges_deliveries_over_http_and_amqps_on_the_release_image()
    {
        var fixture = Environment.GetEnvironmentVariable("SPOOL_CONTAINER_FIXTURE")!;
        var http = new Uri(Environment.GetEnvironmentVariable("SPOOL_CONTAINER_HTTP")!);
        var amqp = new Uri(Environment.GetEnvironmentVariable("SPOOL_CONTAINER_AMQPS")!);
        var producer = (await File.ReadAllTextAsync(Path.Combine(fixture, "publisher.key"))).Trim();
        var worker = (await File.ReadAllTextAsync(Path.Combine(fixture, "worker.key"))).Trim();
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        var target = PublishTarget.Queue("jobs");
        var httpPublisher = new MessagePublisher(new SpoolClient(http, "demo", new ApiKeyCredentialProvider(producer)));
        var first = await httpPublisher.PublishJsonAsync(target, "job.http", new TestJob(16), cancellationToken: deadline.Token);

        using var root = X509Certificate2.CreateFromPem(
            await File.ReadAllTextAsync(Path.Combine(fixture, "config", "tls.crt"), deadline.Token));
        var factory = new AmqpFactory();
        factory.SSL.RemoteCertificateValidationCallback = (_, peer, _, errors) =>
        {
            if (peer is not X509Certificate2 certificate || (errors & ~SslPolicyErrors.RemoteCertificateChainErrors) != 0)
                return false;
            using var chain = new X509Chain();
            chain.ChainPolicy.TrustMode = X509ChainTrustMode.CustomRootTrust;
            chain.ChainPolicy.CustomTrustStore.Add(root);
            chain.ChainPolicy.RevocationMode = X509RevocationMode.NoCheck;
            return chain.Build(certificate);
        };
        await using var app = BuildApplication("Amqp", amqp, http, factory, producer, worker);
        var consumers = app.GetServices<IHostedService>().ToArray();
        foreach (var consumer in consumers)
            await consumer.StartAsync(deadline.Token);
        try
        {
            var received = await ReadJobAsync(app.GetRequiredService<Observations>(), 16, 1, deadline.Token);
            Assert.Equal(first.MessageId, received.MessageId);
        }
        finally
        {
            await Task.WhenAll(consumers.Select(consumer => consumer.StopAsync(deadline.Token)));
        }

        var second = await app.GetRequiredService<MessagePublisher>()
            .PublishJsonAsync(target, "job.amqp", new TestJob(17), cancellationToken: deadline.Token);
        Assert.Equal(1, second.DeliveryCount);
        var httpWorker = new SpoolClient(http, "demo", new ApiKeyCredentialProvider(worker));
        var delivery = Assert.Single(await httpWorker.ReceiveAsync(Queue, new(), deadline.Token));
        Assert.Equal(second.MessageId, delivery.Message.MessageId);
        await httpWorker.CompleteAsync(delivery.Lease, deadline.Token);
        Assert.Empty(await httpWorker.ReceiveAsync(Queue, new(), deadline.Token));
    }

    private sealed class ContainerFactAttribute : FactAttribute
    {
        public ContainerFactAttribute()
        {
            if (string.IsNullOrEmpty(Environment.GetEnvironmentVariable("SPOOL_CONTAINER_FIXTURE")))
                Skip = "The release candidate job provisions the container fixture.";
        }
    }

    [AmqpFact]
    [Trait("Category", "Integration")]
    public async Task Dead_letter_confirms_the_same_durable_outcome_over_http_and_amqps()
    {
        await using var environment = await StartAmqpBrokerAsync();
        var (broker, scratch, certificate, port, _, _) = environment;
        var (producer, worker, _, factory) = await ConfigureAmqpBrokerAsync(scratch, environment.Control, certificate);
        var db = Path.Combine(scratch.Path, "broker.db");
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(35));
        var ct = deadline.Token;
        foreach (var transport in new[] { "Http", "Amqp" })
        {
            var amqp = transport == "Amqp";
            await using var app = BuildApplication(transport, amqp ? new Uri($"amqps://127.0.0.1:{port}") : broker.Address,
                amqp ? broker.Address : null, factory, producer.Secret, worker.Secret, onlyTarget: Queue);
            var publisher = app.GetRequiredService<MessagePublisher>();
            var seen = app.GetRequiredService<Observations>();
            var target = PublishTarget.Queue("jobs");
            var rejected = await publisher.PublishJsonAsync(target, "job.invalid", new TestJob(-1), cancellationToken: ct);
            var consumer = Assert.Single(app.GetServices<IHostedService>());
            await consumer.StartAsync(ct);
            try
            {
                // The handler records the invalid job only after DeadLetterAsync returns.
                var delivery = await ReadJobAsync(seen, -1, 1, ct);
                Assert.Equal(rejected.MessageId, delivery.MessageId);
                var result = await RunCommandAsync("sqlite3", "-readonly", db, $"""
                    SELECT d.state,d.dead_letter_reason,d.attempt_count,a.outcome,a.failure,a.transport,
                           a.finished_at_ms=d.dead_lettered_at_unix_ms,a.retry_delay_ms IS NULL,
                           d.lease_token IS NULL AND d.lease_owner_application IS NULL
                    FROM deliveries d JOIN delivery_attempts a ON a.delivery_id=d.id
                    WHERE d.id={long.Parse(delivery.DeliveryId)}
                    """);
                Assert.Equal($"dead_lettered|consumer_rejected|1|dead_lettered|consumer_rejected|{transport.ToLowerInvariant()}|1|1|1",
                    result.Trim());

                var next = await publisher.PublishJsonAsync(target, "job.valid", new TestJob(71), cancellationToken: ct);
                var handled = await ReadJobAsync(seen, 71, 1, ct);
                Assert.Equal(next.MessageId, handled.MessageId);
                await WaitForCompletionAsync(db, handled.DeliveryId, ct);
            }
            finally
            {
                await consumer.StopAsync(ct);
            }
        }
    }

    [AmqpFact]
    [Trait("Category", "Integration")]
    public async Task Scheduled_publishes_use_the_same_sdk_contract_over_http_and_amqps()
    {
        await using var environment = await StartAmqpBrokerAsync();
        var (broker, scratch, certificate, port, _, _) = environment;
        var (producer, worker, _, factory) = await ConfigureAmqpBrokerAsync(scratch, environment.Control, certificate);
        var http = broker.Address;
        var amqp = new Uri($"amqps://127.0.0.1:{port}");
        await using var httpApp = BuildApplication("Http", http, null, factory, producer.Secret, worker.Secret);
        await using var amqpApp = BuildApplication("Amqp", amqp, http, factory, producer.Secret, worker.Secret,
            onlyTarget: Queue);
        var httpPublisher = httpApp.GetRequiredService<MessagePublisher>();
        var amqpPublisher = amqpApp.GetRequiredService<MessagePublisher>();
        var amqpServices = amqpApp.GetServices<IHostedService>().ToArray();
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(25));
        foreach (var service in amqpServices)
            await service.StartAsync(deadline.Token);

        try
        {
            foreach (var publisher in new[] { httpPublisher, amqpPublisher })
            {
                var error = await Assert.ThrowsAsync<SpoolApiException>(() => publisher.PublishJsonAsync(
                    PublishTarget.Queue("jobs"), "job.invalid", new TestJob(40),
                    new PublishOptions { ScheduledAt = DateTimeOffset.UtcNow.AddDays(31) }, deadline.Token));
                Assert.Equal("invalid_schedule", error.ErrorCode);
                Assert.Equal(SpoolFailureOutcome.Rejected, error.Outcome);
            }

            var scheduledAt = DateTimeOffset.UtcNow.AddSeconds(5);
            var options = new PublishOptions { ScheduledAt = scheduledAt, DeduplicationKey = "scheduled", TimeToLive = TimeSpan.FromSeconds(15) };
            var viaHttp = await httpPublisher.PublishJsonAsync(PublishTarget.Queue("jobs"), "job.schedule", new TestJob(41), options, deadline.Token);
            var viaAmqp = await amqpPublisher.PublishJsonAsync(PublishTarget.Queue("sdk-amqp"), "job.schedule", new TestJob(42), options, deadline.Token);

            var receiver = new SpoolClient(http, "demo", new ApiKeyCredentialProvider(worker.Secret));
            var httpTarget = DeliveryTarget.Queue("sdk-amqp");
            Assert.Empty(await receiver.ReceiveAsync(httpTarget, new(), deadline.Token));
            var waiting = receiver.ReceiveAsync(httpTarget, new ReceiveOptions { Wait = TimeSpan.FromSeconds(10) }, deadline.Token);

            var handled = await ReadJobAsync(amqpApp.GetRequiredService<Observations>(), 41, 1, deadline.Token);
            Assert.True(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() >= scheduledAt.ToUnixTimeMilliseconds());
            Assert.Equal(viaHttp.MessageId, handled.MessageId);
            await WaitForCompletionAsync(Path.Combine(scratch.Path, "broker.db"), handled.DeliveryId, deadline.Token);

            var leased = Assert.Single(await waiting);
            Assert.Equal(viaAmqp.MessageId, leased.Message.MessageId);
            await receiver.CompleteAsync(leased.Lease, deadline.Token);
            var repeated = await httpPublisher.PublishJsonAsync(PublishTarget.Queue("sdk-amqp"),
                "job.schedule", new TestJob(42), options, deadline.Token);
            Assert.Equal(viaAmqp with { Outcome = PublishOutcome.Existing }, repeated);
        }
        finally
        {
            await Task.WhenAll(amqpServices.Select(service => service.StopAsync(CancellationToken.None)));
        }
    }

    [AmqpFact]
    [Trait("Category", "Integration")]
    public async Task Keyed_topic_preserves_order_independently_for_http_and_amqps_subscribers()
    {
        await using var environment = await StartAmqpBrokerAsync();
        var (broker, scratch, certificate, port, _, _) = environment;
        var (producer, worker, _, factory) = await ConfigureAmqpBrokerAsync(scratch, environment.Control, certificate);
        var audit = DeliveryTarget.Subscription("events", "audit");
        await using var app = BuildApplication("Amqp", new Uri($"amqps://127.0.0.1:{port}"),
            broker.Address, factory, producer.Secret, worker.Secret, onlyTarget: audit);
        var amqp = app.GetRequiredService<MessagePublisher>();
        var http = new MessagePublisher(new SpoolClient(broker.Address, "demo", new ApiKeyCredentialProvider(producer.Secret)));
        var receiver = new SpoolClient(broker.Address, "demo", new ApiKeyCredentialProvider(worker.Secret));
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(35));
        var ct = deadline.Token;
        var topic = PublishTarget.Topic("events");
        var report = DeliveryTarget.Subscription("events", "report");
        var options = new PublishOptions { OrderingKey = "order:42", DeduplicationKey = "event-1" };
        var first = await http.PublishJsonAsync(topic, "job.first", new TestJob(21), options, ct);
        var replay = await amqp.PublishJsonAsync(topic, "job.first", new TestJob(21), options, ct);
        Assert.Equal(first with { Outcome = PublishOutcome.Existing }, replay);
        Assert.Equal(2, first.DeliveryCount);
        var second = await amqp.PublishJsonAsync(topic, "job.next", new TestJob(22),
            new PublishOptions { OrderingKey = options.OrderingKey }, ct);
        Assert.Equal(2, second.DeliveryCount);

        // Keep the HTTP lease open while the AMQPS handler settles both copies in audit.
        var head = Assert.Single(await receiver.ReceiveAsync(report, new() { Limit = 2 }, ct));
        Assert.Equal(first.MessageId, head.Message.MessageId);
        Assert.Equal(options.OrderingKey, head.Message.OrderingKey);
        var consumer = Assert.Single(app.GetServices<IHostedService>());
        await consumer.StartAsync(ct);
        try
        {
            var seen = app.GetRequiredService<Observations>().Deliveries.Reader;
            foreach (var expected in new[] { first, second })
            {
                var delivered = await seen.ReadAsync(ct);
                Assert.Equal(audit, delivered.Target);
                Assert.Equal(expected.MessageId, delivered.MessageId);
                Assert.Equal(options.OrderingKey, delivered.OrderingKey);
                await WaitForCompletionAsync(Path.Combine(scratch.Path, "broker.db"), delivered.DeliveryId, ct);
            }
            Assert.Empty(await receiver.ReceiveAsync(report, new(), ct));
            await receiver.CompleteAsync(head.Lease, ct);
            var next = Assert.Single(await receiver.ReceiveAsync(report, new(), ct));
            Assert.Equal(second.MessageId, next.Message.MessageId);
            await receiver.CompleteAsync(next.Lease, ct);
        }
        finally
        {
            await consumer.StopAsync(ct);
        }
    }

    [AmqpFact]
    [Trait("Category", "Integration")]
    public async Task Sdk_switches_transport_with_pending_work_and_receipts()
    {
        await using var environment = await StartAmqpBrokerAsync();
        var (broker, scratch, certificate, port, _, _) = environment;
        var (producer, worker, policy, factory) = await ConfigureAmqpBrokerAsync(scratch, environment.Control, certificate);
        var http = broker.Address;
        var amqp = new Uri($"amqps://127.0.0.1:{port}");
        await using var httpApp = BuildApplication("Http", http, null, factory, producer.Secret, worker.Secret);
        await using var amqpApp = BuildApplication("Amqp", amqp, http, factory, producer.Secret, worker.Secret);
        var httpPublisher = httpApp.GetRequiredService<MessagePublisher>();
        var amqpPublisher = amqpApp.GetRequiredService<MessagePublisher>();
        var target = PublishTarget.Queue("jobs");
        var topic = PublishTarget.Topic("events");
        var secondTopic = PublishTarget.Topic("metrics");
        var db = Path.Combine(scratch.Path, "broker.db");

        var options = new PublishOptions
        {
            DeduplicationKey = "transport-switch",
            OrderingKey = "order:42",
            CorrelationId = "transport-budget",
            TimeToLive = TimeSpan.FromMinutes(2),
            Headers = [new MessageHeader("x-origin", "transport-test")]
        };
        var first = await httpPublisher.PublishJsonAsync(target, "job.queued", new TestJob(1), options);
        var replay = await amqpPublisher.PublishJsonAsync(target, "job.queued", new TestJob(1), options);
        Assert.Equal(first with { Outcome = PublishOutcome.Existing }, replay);
        await Assert.ThrowsAsync<SpoolDeduplicationConflictException>(() =>
            amqpPublisher.PublishJsonAsync(target, "job.queued", new TestJob(2), options));

        foreach (var publisher in new[] { httpPublisher, amqpPublisher })
        {
            foreach (var reserved in new[] { "spool-deduplication-key", "Spool-Deduplication-Key" })
            {
                var error = await Assert.ThrowsAsync<ArgumentException>(() => publisher.PublishJsonAsync(
                    topic, "job.reserved", new TestJob(3), new PublishOptions { Headers = [new(reserved, "caller-key")] }));
                Assert.Contains(nameof(PublishOptions.DeduplicationKey), error.Message);
            }

            var fanout = await publisher.PublishJsonAsync(topic, "job.queued", new TestJob(3));
            Assert.Equal(PublishOutcome.Created, fanout.Outcome);
            Assert.Equal(2, fanout.DeliveryCount);
            var unmatched = await Assert.ThrowsAsync<SpoolApiException>(() =>
                publisher.PublishJsonAsync(topic, "skip.queued", new TestJob(4)));
            Assert.Equal("no_matching_subscriptions", unmatched.ErrorCode);
            Assert.Equal(SpoolFailureOutcome.Rejected, unmatched.Outcome);
        }

        Assert.Equal(1, (await amqpPublisher.PublishJsonAsync(secondTopic, "job.metrics", new TestJob(5))).DeliveryCount);
        Assert.Equal(2, (await amqpPublisher.PublishJsonAsync(topic, "job.report", new TestJob(6))).DeliveryCount);
        Assert.Equal(1, (await amqpPublisher.PublishJsonAsync(secondTopic, "job.metrics", new TestJob(7))).DeliveryCount);

        var amqpSeen = amqpApp.GetRequiredService<Observations>();
        var amqpServices = amqpApp.GetServices<IHostedService>().ToArray();
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(35));
        foreach (var service in amqpServices)
            await service.StartAsync(deadline.Token);

        var retry = await ReadJobAsync(amqpSeen, 1, 2, deadline.Token);
        Assert.Equal(first.MessageId, retry.MessageId);
        Assert.Equal("transport-budget", retry.CorrelationId);
        Assert.Equal("transport-switch", retry.DeduplicationKey);
        Assert.Equal("order:42", retry.OrderingKey);
        Assert.Equal(first.AcceptedAt, retry.AcceptedAt);
        Assert.Equal(TimeSpan.FromMinutes(2), retry.TimeToLive);
        Assert.Equal(new MessageHeader("x-origin", "transport-test"), Assert.Single(retry.Headers));
        await WaitForCompletionAsync(db, retry.DeliveryId, deadline.Token);

        await environment.Control("policy", "apply", "--file", policy);
        var afterUpdate = await amqpPublisher.PublishJsonAsync(target, "job.reconnected", new TestJob(8),
            new PublishOptions { DeduplicationKey = "transport-reconnect" }, deadline.Token);
        var reconnected = await ReadJobAsync(amqpSeen, 8, 1, deadline.Token);
        Assert.Equal(afterUpdate.MessageId, reconnected.MessageId);
        await WaitForCompletionAsync(db, reconnected.DeliveryId, deadline.Token);

        // A running handler drains while the service stops accepting new transfers.
        await amqpPublisher.PublishJsonAsync(target, "job.draining", new TestJob(9), cancellationToken: deadline.Token);
        var draining = await ReadJobAsync(amqpSeen, 9, 1, deadline.Token);
        var stopped = Task.WhenAll(amqpServices.Select(service => service.StopAsync(deadline.Token)));
        Assert.False(stopped.IsCompleted);
        amqpSeen.ReleaseDrain.TrySetResult();
        await stopped;
        await WaitForCompletionAsync(db, draining.DeliveryId, deadline.Token);

        // Raw byte publish over AMQPS remains visible to the same typed HTTP handler.
        var raw = await amqpPublisher.PublishAsync(target, "job.switch", "application/json",
            """{"id":10}"""u8.ToArray(), cancellationToken: deadline.Token);
        var httpServices = httpApp.GetServices<IHostedService>().ToArray();
        foreach (var service in httpServices)
            await service.StartAsync(deadline.Token);
        var received = await ReadJobAsync(httpApp.GetRequiredService<Observations>(), 10, 1, deadline.Token);
        Assert.Equal(raw.MessageId, received.MessageId);
        await WaitForCompletionAsync(db, received.DeliveryId, deadline.Token);
        await Task.WhenAll(httpServices.Select(service => service.StopAsync(deadline.Token)));

        var producerControl = new SpoolClient(http, "demo", new ApiKeyCredentialProvider(producer.Secret));
        var invalidHeader = await Assert.ThrowsAsync<SpoolApiException>(() => producerControl.PublishAsync(new PublishMessage
        {
            Target = topic,
            Subject = "job.reserved",
            ContentType = "application/json",
            Payload = "{}"u8.ToArray(),
            Headers = [new("spool-deduplication-key", "caller-key")]
        }, deadline.Token));
        Assert.Equal(System.Net.HttpStatusCode.BadRequest, invalidHeader.StatusCode);
        Assert.Equal("0", (await RunCommandAsync("sqlite3", "-readonly", db,
            "SELECT count(*) FROM messages WHERE subject = 'job.reserved'")).Trim());
        var workerControl = new SpoolClient(http, "demo", new ApiKeyCredentialProvider(worker.Secret));
        var brokerId = Guid.Parse((await producerControl.GetAmqpCapabilitiesAsync(deadline.Token)).Instance);
        var receiptId = Guid.Parse((await RunCommandAsync("sqlite3", "-readonly", db,
            $"SELECT id FROM amqp_publish_receipts WHERE message_id = {long.Parse(raw.MessageId)}")).Trim());
        Assert.Equal(raw, await producerControl.ForAmqpInstance(brokerId).ReadAmqpReceiptAsync(receiptId, deadline.Token));
        var foreignReceipt = await Assert.ThrowsAsync<SpoolApiException>(() =>
            workerControl.ForAmqpInstance(brokerId).ReadAmqpReceiptAsync(receiptId, deadline.Token));
        Assert.Equal(System.Net.HttpStatusCode.NotFound, foreignReceipt.StatusCode);
        var wrongInstance = await Assert.ThrowsAsync<SpoolApiException>(() =>
            producerControl.ForAmqpInstance(Guid.NewGuid()).ReadAmqpReceiptAsync(receiptId, deadline.Token));
        Assert.Equal("amqp_instance_mismatch", wrongInstance.ErrorCode);

        // No message reached the broker when registration, authority, or pairing failed.
        await using var untrusted = BuildApplication("Amqp", amqp, http, null, producer.Secret, worker.Secret);
        var tls = await Assert.ThrowsAsync<SpoolProtocolException>(() => untrusted.GetRequiredService<MessagePublisher>()
            .PublishJsonAsync(target, "job.denied", new TestJob(11), cancellationToken: deadline.Token));
        Assert.Equal(SpoolFailureOutcome.NotSubmitted, tls.Outcome);

        await using var denied = BuildApplication("Amqp", amqp, http, factory, ApiKey, worker.Secret);
        var invalid = await Assert.ThrowsAnyAsync<SpoolException>(() => denied.GetRequiredService<MessagePublisher>()
            .PublishJsonAsync(target, "job.denied", new TestJob(11), cancellationToken: deadline.Token));
        Assert.Equal(SpoolFailureOutcome.NotSubmitted, invalid.Outcome);
        await using var deniedHttp = BuildApplication("Http", http, null, factory, ApiKey, worker.Secret);
        await Assert.ThrowsAsync<SpoolAuthenticationException>(() => deniedHttp.GetRequiredService<MessagePublisher>()
            .PublishJsonAsync(target, "job.denied", new TestJob(11), cancellationToken: deadline.Token));
        await using var wrongNamespace = BuildApplication("Amqp", amqp, http, factory,
            producer.Secret, worker.Secret, scope: "other");
        var mismatch = await Assert.ThrowsAnyAsync<SpoolException>(() => wrongNamespace.GetRequiredService<MessagePublisher>()
            .PublishJsonAsync(target, "job.denied", new TestJob(11), cancellationToken: deadline.Token));
        Assert.Equal(SpoolFailureOutcome.NotSubmitted, mismatch.Outcome);

        await using var unpaired = await StartAmqpBrokerAsync();
        await using var wrongControl = BuildApplication("Amqp", amqp, unpaired.Broker.Address,
            factory, producer.Secret, worker.Secret);
        var unreachable = await Assert.ThrowsAsync<SpoolProtocolException>(() => wrongControl.GetRequiredService<MessagePublisher>()
            .PublishJsonAsync(target, "job.denied", new TestJob(11), cancellationToken: deadline.Token));
        Assert.Equal(SpoolFailureOutcome.NotSubmitted, unreachable.Outcome);
        Assert.Equal("0", (await RunCommandAsync("sqlite3", "-readonly", db,
            "SELECT count(*) FROM messages WHERE subject = 'job.denied'")).Trim());

        // The publish and correlated receipt must roll back together on a write failure.
        await RunCommandAsync("sqlite3", db, """
            CREATE TRIGGER reject_test_receipt BEFORE INSERT ON amqp_publish_receipts
            BEGIN SELECT RAISE(ABORT, 'receipt write failure'); END;
            """);
        var rolledBack = await Assert.ThrowsAsync<SpoolProtocolException>(() =>
            amqpPublisher.PublishJsonAsync(topic, "job.receipt-failure", new TestJob(12), cancellationToken: deadline.Token));
        Assert.Equal(SpoolFailureOutcome.Unknown, rolledBack.Outcome);
        Assert.Equal("0", (await RunCommandAsync("sqlite3", "-readonly", db,
            "SELECT count(*) FROM messages WHERE subject = 'job.receipt-failure'")).Trim());
    }

    [AmqpFact]
    [Trait("Category", "Integration")]
    public async Task Amqp_worker_recovers_from_a_transient_credential_failure()
    {
        await using var environment = await StartAmqpBrokerAsync();
        var (broker, scratch, certificate, port, _, _) = environment;
        var (producer, worker, _, factory) = await ConfigureAmqpBrokerAsync(scratch, environment.Control, certificate);
        var credentials = new FailOnceCredentialProvider(worker.Secret);
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton<Observations>();
        builder.Services.AddSingleton(new AmqpTransport(() => factory));
        builder.Services.AddSpool(settings =>
        {
            settings.Transport = SpoolTransport.Amqp;
            settings.BaseAddress = new Uri($"amqps://127.0.0.1:{port}");
            settings.AmqpControlAddress = broker.Address;
        }).UseConsumerCredentials("worker", credentials)
            .AddConsumer<TestJob, TestHandler>(Queue, options => options.CredentialName = "worker");

        var httpPublisher = new MessagePublisher(new SpoolClient(broker.Address, "demo", new ApiKeyCredentialProvider(producer.Secret)));
        var receipt = await httpPublisher.PublishJsonAsync(PublishTarget.Queue("jobs"), "job.credentials", new TestJob(13));
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        using var host = builder.Build();
        await host.StartAsync(deadline.Token);
        try
        {
            var delivery = await ReadJobAsync(host.Services.GetRequiredService<Observations>(), 13, 1, deadline.Token);
            Assert.Equal(receipt.MessageId, delivery.MessageId);
            Assert.True(credentials.Attempts > 1);
            Assert.False(host.Services.GetRequiredService<IHostApplicationLifetime>().ApplicationStopping.IsCancellationRequested);
            await WaitForCompletionAsync(Path.Combine(scratch.Path, "broker.db"), delivery.DeliveryId, deadline.Token);
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [AmqpFact]
    [Trait("Category", "Integration")]
    public async Task Amqp_worker_recovers_when_broker_authentication_is_temporarily_unavailable()
    {
        await using var environment = await StartAmqpBrokerAsync();
        var (broker, scratch, certificate, port, _, _) = environment;
        var (producer, worker, _, factory) = await ConfigureAmqpBrokerAsync(scratch, environment.Control, certificate);
        var database = Path.Combine(scratch.Path, "broker.db");
        var publisher = new MessagePublisher(new SpoolClient(
            broker.Address, "demo", new ApiKeyCredentialProvider(producer.Secret)));
        var receipt = await publisher.PublishJsonAsync(PublishTarget.Queue("jobs"), "job.auth-recovery", new TestJob(15));

        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        var address = new Uri($"amqps://127.0.0.1:{port}");
        var invalid = new AmqpConnection(address, new ApiKeyCredentialProvider(ApiKey), factory);
        var denied = await Assert.ThrowsAsync<global::Amqp.AmqpException>(
            () => invalid.ConnectAsync(null, deadline.Token));
        Assert.Equal("Sasl negotiation failed with code Auth.", denied.Error.Description);

        var credentials = new ObserveReconnectCredentialProvider(worker.Secret);
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton<Observations>();
        builder.Services.AddSingleton(new AmqpTransport(() => factory));
        builder.Services.AddSpool(settings =>
        {
            settings.Transport = SpoolTransport.Amqp;
            settings.BaseAddress = address;
            settings.AmqpControlAddress = broker.Address;
        }).UseConsumerCredentials("worker", credentials)
            .AddConsumer<TestJob, TestHandler>(Queue, options => options.CredentialName = "worker");

        // Make the storage operation used for API-key authentication fail inside the running broker.
        await RunCommandAsync("sqlite3", database, ".timeout 2000", "ALTER TABLE api_keys RENAME TO offline_api_keys");
        using var host = builder.Build();
        await host.StartAsync(deadline.Token);
        try
        {
            await credentials.Reconnected.Task.WaitAsync(deadline.Token);
            await RunCommandAsync("sqlite3", database, ".timeout 2000", "ALTER TABLE offline_api_keys RENAME TO api_keys");
            var handled = await ReadJobAsync(host.Services.GetRequiredService<Observations>(), 15, 1, deadline.Token);
            Assert.Equal(receipt.MessageId, handled.MessageId);
            await WaitForCompletionAsync(database, handled.DeliveryId, deadline.Token);
            Assert.False(host.Services.GetRequiredService<IHostApplicationLifetime>().ApplicationStopping.IsCancellationRequested);
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [AmqpFact]
    [Trait("Category", "Integration")]
    public async Task Amqp_receipt_is_recoverable_after_a_read_failure_without_republishing()
    {
        await using var environment = await StartAmqpBrokerAsync();
        var (broker, scratch, certificate, port, _, _) = environment;
        var (producer, worker, _, factory) = await ConfigureAmqpBrokerAsync(scratch, environment.Control, certificate);
        var amqp = new Uri($"amqps://127.0.0.1:{port}");
        var fault = new ReceiptReadFault();
        await using var app = BuildApplication("Amqp", amqp, broker.Address, factory, producer.Secret, worker.Secret,
            configure: services => services.AddHttpClient(HttpResources.BrokerClient)
                .AddHttpMessageHandler(() => new ReceiptFaultHandler(fault)));
        var publisher = app.GetRequiredService<MessagePublisher>();

        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(25));
        var error = await Assert.ThrowsAsync<SpoolPublishReceiptUnavailableException>(() =>
            publisher.PublishJsonAsync(PublishTarget.Topic("events"), "job.recover-receipt", new TestJob(14),
                cancellationToken: deadline.Token));
        Assert.Equal(SpoolFailureOutcome.Accepted, error.Outcome);
        Assert.NotEqual(Guid.Empty, error.ReceiptId);

        await using var anotherIdentity = BuildApplication("Amqp", amqp, broker.Address, factory, worker.Secret, worker.Secret);
        var forbidden = await Assert.ThrowsAsync<SpoolApiException>(() => anotherIdentity
            .GetRequiredService<MessagePublisher>().RecoverPublishReceiptAsync(error.ReceiptId, deadline.Token));
        Assert.Equal(System.Net.HttpStatusCode.NotFound, forbidden.StatusCode);

        fault.Enabled = false;
        var receipt = await publisher.RecoverPublishReceiptAsync(error.ReceiptId, deadline.Token);
        Assert.Equal(PublishOutcome.Created, receipt.Outcome);
        Assert.Equal(2, receipt.DeliveryCount);
        Assert.Equal(receipt, await publisher.RecoverPublishReceiptAsync(error.ReceiptId, deadline.Token));

        // A new broker instance can look up the same persisted receipt.
        await broker.StopAsync();
        await using var restarted = await BrokerProcess.StartAsync(scratch.Path, access: Path.Combine(scratch.Path, "access.toml"));
        await using var newApp = BuildApplication("Amqp", amqp, restarted.Address, factory, producer.Secret, worker.Secret);
        Assert.Equal(receipt, await newApp.GetRequiredService<MessagePublisher>()
            .RecoverPublishReceiptAsync(error.ReceiptId, deadline.Token));

        var database = Path.Combine(scratch.Path, "broker.db");
        Assert.Equal($"{receipt.MessageId}|1", (await RunCommandAsync("sqlite3", "-readonly", database, """
            SELECT min(id), count(*) FROM messages WHERE subject = 'job.recover-receipt' AND deduplication_key IS NULL
            """)).Trim());
        Assert.Equal("2", (await RunCommandAsync("sqlite3", "-readonly", database,
            "SELECT count(*) FROM deliveries")).Trim());
    }

    private sealed class ObserveReconnectCredentialProvider(string key) : ICredentialProvider
    {
        private int _attempts;
        internal TaskCompletionSource Reconnected { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public ValueTask<string> GetTokenAsync(CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (Interlocked.Increment(ref _attempts) == 2)
                Reconnected.TrySetResult();
            return ValueTask.FromResult(key);
        }
    }

    private sealed class FailOnceCredentialProvider(string key) : ICredentialProvider
    {
        private int _attempts;

        internal int Attempts => Volatile.Read(ref _attempts);

        public ValueTask<string> GetTokenAsync(CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return Interlocked.Increment(ref _attempts) == 1
                ? ValueTask.FromException<string>(new HttpRequestException("Temporary credential failure."))
                : ValueTask.FromResult(key);
        }
    }

    private sealed class ReceiptReadFault
    {
        internal volatile bool Enabled = true;
    }

    private sealed class ReceiptFaultHandler(ReceiptReadFault fault) : DelegatingHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            if (fault.Enabled && request.RequestUri!.AbsolutePath.Contains("/publish-receipts/", StringComparison.Ordinal))
                throw new HttpRequestException("Temporary receipt endpoint failure.");
            return base.SendAsync(request, cancellationToken);
        }
    }

    [Rc4Fact]
    [Trait("Category", "Compatibility")]
    public async Task Rc4_supports_native_amqp_and_rejects_unavailable_sdk_capability_before_submission()
    {
        await using var environment = await StartAmqpBrokerAsync(Environment.GetEnvironmentVariable("SPOOL_RC4_INTEGRATION_BINARY"));
        var (broker, scratch, certificate, port, _, _) = environment;
        var (publisher, worker, _, factory) = await ConfigureAmqpBrokerAsync(scratch, environment.Control, certificate);
        var origin = new Uri($"amqps://127.0.0.1:{port}");
        await using var app = BuildApplication("Amqp", origin, broker.Address, factory, publisher.Secret, worker.Secret);
        var error = await Assert.ThrowsAsync<SpoolProtocolException>(() => app.GetRequiredService<MessagePublisher>()
            .PublishJsonAsync(PublishTarget.Queue("jobs"), "job.sdk", new TestJob(1)));
        Assert.Equal(SpoolFailureOutcome.NotSubmitted, error.Outcome);
        Assert.Contains("does not support the AMQP receipt and settlement capability", error.Message);

        var address = new global::Amqp.Address("127.0.0.1", port, "spool", publisher.Secret, "/", "amqps");
        using var timeout = new CancellationTokenSource(AmqpTimeout);
        var connection = await factory.CreateAsync(address, timeout.Token);
        try
        {
            var sender = new global::Amqp.SenderLink(new global::Amqp.Session(connection), "test-publisher", "queue:jobs");
            using var packet = BinaryMessage();
            await sender.SendAsync(packet, AmqpTimeout);
            var client = new SpoolClient(broker.Address, "demo", new ApiKeyCredentialProvider(worker.Secret));
            var delivery = Assert.Single(await client.ReceiveAsync(Queue, new()));
            await client.CompleteAsync(delivery.Lease);
            Assert.Empty(await client.ReceiveAsync(Queue, new()));
        }
        finally { await connection.CloseAsync(AmqpTimeout); }
    }

    private sealed class Rc4FactAttribute : FactAttribute
    {
        public Rc4FactAttribute()
        {
            if (!(OperatingSystem.IsMacOS() || OperatingSystem.IsLinux())
                || string.IsNullOrEmpty(Environment.GetEnvironmentVariable("SPOOL_RC4_INTEGRATION_BINARY")))
                Skip = "Set SPOOL_RC4_INTEGRATION_BINARY to an AMQP-enabled broker built from the RC.4 tag.";
        }
    }

    [Fact]
    public void Sdk_validates_transport_and_work_budget_on_registration()
    {
        var services = new ServiceCollection();
        var amqp = new Uri("amqps://broker.example.test:5671");
        var control = new Uri("https://broker.example.test");
        void Configure(SpoolOptions settings)
        {
            settings.Transport = SpoolTransport.Amqp;
            settings.BaseAddress = amqp;
            settings.AmqpControlAddress = control;
        }
        Assert.Throws<ArgumentException>(() => services.AddSpool(settings =>
        {
            Configure(settings);
            settings.Namespace = "bad/scope";
        }));
        Assert.Throws<ArgumentException>(() => services.AddSpool(settings =>
        {
            Configure(settings);
            settings.BaseAddress = new Uri("amqp://broker.example.test");
        }));
        var builder = services.AddSpool(Configure);
        Assert.Throws<ArgumentException>(() => builder.AddConsumer<TestJob, TestHandler>(Queue,
            options => options.MaxProcessingDuration = TimeSpan.FromSeconds(26)));
        Assert.Throws<ArgumentException>(() => builder.AddConsumer<TestJob, TestHandler>(Queue,
            options => options.LeaseRenewalInterval = TimeSpan.FromSeconds(2)));
        Assert.Throws<ArgumentException>(() => builder.AddConsumer<TestJob, TestHandler>(Queue,
            options => options.MaxConcurrency = 2));
        Assert.Throws<InvalidOperationException>(() => builder.AddConsumer<TestJob, TestHandler>(Queue,
            options => options.CredentialName = "missing"));
    }

    private static ServiceProvider BuildApplication(string transport, Uri address, Uri? control, AmqpFactory? factory,
        string publisherKey, string workerKey, string scope = "demo", Action<IServiceCollection>? configure = null,
        DeliveryTarget? onlyTarget = null)
    {
        var configuration = new ConfigurationManager();
        configuration["Transport"] = transport;
        configuration["BaseAddress"] = address.AbsoluteUri;
        configuration["AmqpControlAddress"] = control?.AbsoluteUri;
        configuration["Namespace"] = scope;
        var services = new ServiceCollection();
        services.AddSingleton<Observations>();
        if (factory is not null)
            services.AddSingleton(new AmqpTransport(() => factory));
        configuration["PublisherApiKey"] = publisherKey;
        configuration["WorkerApiKeys:worker"] = workerKey;
        var builder = services.AddSpool(configuration);
        DeliveryTarget[] targets = onlyTarget is null ? [Queue, DeliveryTarget.Subscription("events", "audit")] : [onlyTarget];
        foreach (var target in targets)
            builder.AddConsumer<TestJob, TestHandler>(target, options => options.CredentialName = "worker");
        configure?.Invoke(services);
        return services.BuildServiceProvider();
    }

    private static async Task<MessageContext<TestJob>> ReadJobAsync(Observations seen,
        int job, ulong attempt, CancellationToken token)
    {
        while (true)
        {
            var context = await seen.Deliveries.Reader.ReadAsync(token);
            if (context.Payload.Id == job && context.AttemptCount == attempt && context.Target == Queue)
                return context;
        }
    }

    private static async Task WaitForCompletionAsync(string database, string id, CancellationToken token)
    {
        while ((await RunCommandAsync("sqlite3", "-readonly", database,
            $"SELECT state FROM deliveries WHERE id = {long.Parse(id)}")).Trim() != "completed")
            await Task.Delay(TimeSpan.FromMilliseconds(50), token);
    }

    internal sealed record TestJob(int Id);

    internal sealed class Observations
    {
        internal Channel<MessageContext<TestJob>> Deliveries { get; } = Channel.CreateUnbounded<MessageContext<TestJob>>();
        internal TaskCompletionSource ReleaseDrain { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    internal sealed class TestHandler(Observations observations) : IMessageHandler<TestJob>
    {
        public async Task HandleAsync(MessageContext<TestJob> context, CancellationToken cancellationToken)
        {
            if (context.Payload.Id < 0)
                await context.DeadLetterAsync(cancellationToken);
            await observations.Deliveries.Writer.WriteAsync(context, cancellationToken);
            if (context.Payload.Id == 1 && context.AttemptCount == 1)
                throw new InvalidOperationException("Exercise broker retry.");
            if (context.Payload.Id == 9)
                await observations.ReleaseDrain.Task.WaitAsync(cancellationToken);
        }
    }
}
