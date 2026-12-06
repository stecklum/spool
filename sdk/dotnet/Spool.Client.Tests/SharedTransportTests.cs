using System.Threading.Channels;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Spool.Client.Amqp;
using AmqpFactory = Amqp.ConnectionFactory;
using static Spool.Client.Tests.TestSupport;


namespace Spool.Client.Tests;

public sealed partial class BrokerIntegrationTests
{
    [AmqpFact]
    [Trait("Category", "Integration")]
    public async Task Shared_sdk_switches_transport_with_pending_work_and_receipts()
    {
        await using var environment = await StartAmqpBrokerAsync();
        var (broker, scratch, certificate, port, _, _) = environment;
        var (producer, worker, policy, factory) = await ConfigureAmqpBrokerAsync(scratch, environment.Control, certificate);
        var http = broker.Address;
        var amqp = new Uri($"amqps://127.0.0.1:{port}");
        await using var httpApp = BuildSharedApplication("Http", http, null, factory, producer.Secret, worker.Secret);
        await using var amqpApp = BuildSharedApplication("Amqp", amqp, http, factory, producer.Secret, worker.Secret);
        var httpPublisher = httpApp.GetRequiredService<MessagePublisher>();
        var amqpPublisher = amqpApp.GetRequiredService<MessagePublisher>();
        var target = PublishTarget.Queue("jobs");
        var topic = PublishTarget.Topic("events");
        var secondTopic = PublishTarget.Topic("metrics");
        var db = Path.Combine(scratch.Path, "broker.db");

        var options = new PublishOptions
        {
            DeduplicationKey = "shared-switch",
            CorrelationId = "shared-budget",
            TimeToLive = TimeSpan.FromMinutes(2),
            Headers = [new MessageHeader("x-origin", "shared-test")]
        };
        var first = await httpPublisher.PublishJsonAsync(target, "job.queued", new SharedJob(1), options);
        var replay = await amqpPublisher.PublishJsonAsync(target, "job.queued", new SharedJob(1), options);
        Assert.Equal(first with { Outcome = PublishOutcome.Existing }, replay);
        await Assert.ThrowsAsync<SpoolDeduplicationConflictException>(() =>
            amqpPublisher.PublishJsonAsync(target, "job.queued", new SharedJob(2), options));

        foreach (var publisher in new[] { httpPublisher, amqpPublisher })
        {
            var fanout = await publisher.PublishJsonAsync(topic, "job.queued", new SharedJob(3));
            Assert.Equal(PublishOutcome.Created, fanout.Outcome);
            Assert.Equal(2, fanout.DeliveryCount);
            var unmatched = await Assert.ThrowsAsync<SpoolApiException>(() =>
                publisher.PublishJsonAsync(topic, "skip.queued", new SharedJob(4)));
            Assert.Equal("no_matching_subscriptions", unmatched.ErrorCode);
            Assert.Equal(SpoolFailureOutcome.Rejected, unmatched.Outcome);
        }

        Assert.Equal(1, (await amqpPublisher.PublishJsonAsync(secondTopic, "job.metrics", new SharedJob(5))).DeliveryCount);
        Assert.Equal(2, (await amqpPublisher.PublishJsonAsync(topic, "job.report", new SharedJob(6))).DeliveryCount);
        Assert.Equal(1, (await amqpPublisher.PublishJsonAsync(secondTopic, "job.metrics", new SharedJob(7))).DeliveryCount);

        var amqpSeen = amqpApp.GetRequiredService<SharedObservations>();
        var amqpServices = amqpApp.GetServices<IHostedService>().ToArray();
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(35));
        foreach (var service in amqpServices)
            await service.StartAsync(deadline.Token);

        var retry = await ReadJobAsync(amqpSeen, 1, 2, deadline.Token);
        Assert.Equal(first.MessageId, retry.MessageId);
        Assert.Equal("shared-budget", retry.CorrelationId);
        Assert.Equal("shared-switch", retry.DeduplicationKey);
        Assert.Equal(first.AcceptedAt, retry.AcceptedAt);
        Assert.Equal(TimeSpan.FromMinutes(2), retry.TimeToLive);
        Assert.Equal(new MessageHeader("x-origin", "shared-test"), Assert.Single(retry.Headers));
        await WaitForCompletionAsync(db, retry.DeliveryId, deadline.Token);

        await environment.Control("policy", "apply", "--file", policy);
        var afterUpdate = await amqpPublisher.PublishJsonAsync(target, "job.reconnected", new SharedJob(8),
            new PublishOptions { DeduplicationKey = "shared-reconnect" }, deadline.Token);
        var reconnected = await ReadJobAsync(amqpSeen, 8, 1, deadline.Token);
        Assert.Equal(afterUpdate.MessageId, reconnected.MessageId);
        await WaitForCompletionAsync(db, reconnected.DeliveryId, deadline.Token);

        // A running handler drains while the service stops accepting new transfers.
        await amqpPublisher.PublishJsonAsync(target, "job.draining", new SharedJob(9), cancellationToken: deadline.Token);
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
        var received = await ReadJobAsync(httpApp.GetRequiredService<SharedObservations>(), 10, 1, deadline.Token);
        Assert.Equal(raw.MessageId, received.MessageId);
        await WaitForCompletionAsync(db, received.DeliveryId, deadline.Token);
        await Task.WhenAll(httpServices.Select(service => service.StopAsync(deadline.Token)));

        var producerControl = new SpoolClient(http, "demo", new ApiKeyCredentialProvider(producer.Secret));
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
        await using var denied = BuildSharedApplication("Amqp", amqp, http, factory, ApiKey, worker.Secret);
        var invalid = await Assert.ThrowsAnyAsync<SpoolException>(() => denied.GetRequiredService<MessagePublisher>()
            .PublishJsonAsync(target, "job.denied", new SharedJob(11), cancellationToken: deadline.Token));
        Assert.Equal(SpoolFailureOutcome.NotSubmitted, invalid.Outcome);
        await using var deniedHttp = BuildSharedApplication("Http", http, null, factory, ApiKey, worker.Secret);
        await Assert.ThrowsAsync<SpoolAuthenticationException>(() => deniedHttp.GetRequiredService<MessagePublisher>()
            .PublishJsonAsync(target, "job.denied", new SharedJob(11), cancellationToken: deadline.Token));
        await using var wrongNamespace = BuildSharedApplication("Amqp", amqp, http, factory,
            producer.Secret, worker.Secret, scope: "other");
        var mismatch = await Assert.ThrowsAnyAsync<SpoolException>(() => wrongNamespace.GetRequiredService<MessagePublisher>()
            .PublishJsonAsync(target, "job.denied", new SharedJob(11), cancellationToken: deadline.Token));
        Assert.Equal(SpoolFailureOutcome.NotSubmitted, mismatch.Outcome);

        await using var unpaired = await StartAmqpBrokerAsync();
        await using var wrongControl = BuildSharedApplication("Amqp", amqp, unpaired.Broker.Address,
            factory, producer.Secret, worker.Secret);
        var unreachable = await Assert.ThrowsAsync<SpoolProtocolException>(() => wrongControl.GetRequiredService<MessagePublisher>()
            .PublishJsonAsync(target, "job.denied", new SharedJob(11), cancellationToken: deadline.Token));
        Assert.Equal(SpoolFailureOutcome.NotSubmitted, unreachable.Outcome);
        Assert.Equal("0", (await RunCommandAsync("sqlite3", "-readonly", db,
            "SELECT count(*) FROM messages WHERE subject = 'job.denied'")).Trim());

        // The publish and correlated receipt must roll back together on a write failure.
        await RunCommandAsync("sqlite3", db, """
            CREATE TRIGGER reject_test_receipt BEFORE INSERT ON amqp_publish_receipts
            BEGIN SELECT RAISE(ABORT, 'receipt write failure'); END;
            """);
        var rolledBack = await Assert.ThrowsAsync<SpoolProtocolException>(() =>
            amqpPublisher.PublishJsonAsync(topic, "job.receipt-failure", new SharedJob(12), cancellationToken: deadline.Token));
        Assert.Equal(SpoolFailureOutcome.Unknown, rolledBack.Outcome);
        Assert.Equal("0", (await RunCommandAsync("sqlite3", "-readonly", db,
            "SELECT count(*) FROM messages WHERE subject = 'job.receipt-failure'")).Trim());
    }

    [Rc4Fact]
    [Trait("Category", "Compatibility")]
    public async Task Rc4_allows_raw_amqp_but_rejects_shared_publishes_before_submission()
    {
        await using var environment = await StartAmqpBrokerAsync(Environment.GetEnvironmentVariable("SPOOL_RC4_INTEGRATION_BINARY"));
        var (broker, scratch, certificate, port, _, _) = environment;
        var (publisher, worker, _, factory) = await ConfigureAmqpBrokerAsync(scratch, environment.Control, certificate);
        var origin = new Uri($"amqps://127.0.0.1:{port}");
        await using var app = BuildSharedApplication("Amqp", origin, broker.Address, factory, publisher.Secret, worker.Secret);
        var error = await Assert.ThrowsAsync<SpoolProtocolException>(() => app.GetRequiredService<MessagePublisher>()
            .PublishJsonAsync(PublishTarget.Queue("jobs"), "job.shared", new SharedJob(1)));
        Assert.Equal(SpoolFailureOutcome.NotSubmitted, error.Outcome);
        Assert.Contains("does not support shared SDK", error.Message);

        await using var raw = new SpoolAmqpPublisher(origin, new ApiKeyCredentialProvider(publisher.Secret), factory);
        await raw.PublishAsync(Publication());
        var client = new SpoolClient(broker.Address, "demo", new ApiKeyCredentialProvider(worker.Secret));
        var delivery = Assert.Single(await client.ReceiveAsync(Queue, new()));
        await client.CompleteAsync(delivery.Lease);
        Assert.Empty(await client.ReceiveAsync(Queue, new()));
    }

    private sealed class Rc4FactAttribute : FactAttribute
    {
        public Rc4FactAttribute()
        {
            if (!(OperatingSystem.IsMacOS() || OperatingSystem.IsLinux())
                || string.IsNullOrEmpty(Environment.GetEnvironmentVariable("SPOOL_RC4_INTEGRATION_BINARY")))
                Skip = "Set SPOOL_RC4_INTEGRATION_BINARY to the broker built from the RC.4 tag with experimental-amqp.";
        }
    }

    [Fact]
    public void Shared_sdk_validates_transport_and_work_budget_on_registration()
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
        Assert.Throws<InvalidOperationException>(() => services.AddSpool(Configure));
        services.AddSpoolAmqp();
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
        Assert.Throws<ArgumentException>(() => builder.AddConsumer<SharedJob, SharedHandler>(Queue,
            options => options.MaxProcessingDuration = TimeSpan.FromSeconds(26)));
        Assert.Throws<ArgumentException>(() => builder.AddConsumer<SharedJob, SharedHandler>(Queue,
            options => options.LeaseRenewalInterval = TimeSpan.FromSeconds(2)));
        Assert.Throws<ArgumentException>(() => builder.AddConsumer<SharedJob, SharedHandler>(Queue,
            options => options.MaxConcurrency = 2));
        Assert.Throws<InvalidOperationException>(() => builder.AddConsumer<SharedJob, SharedHandler>(Queue,
            options => options.CredentialName = "missing"));
    }

    private static ServiceProvider BuildSharedApplication(string transport, Uri address, Uri? control, AmqpFactory factory,
        string publisherKey, string workerKey, string scope = "demo")
    {
        var configuration = new ConfigurationManager();
        configuration["Transport"] = transport;
        configuration["BaseAddress"] = address.AbsoluteUri;
        configuration["AmqpControlAddress"] = control?.AbsoluteUri;
        configuration["Namespace"] = scope;
        var services = new ServiceCollection();
        services.AddSingleton<SharedObservations>();
        services.AddSpoolAmqp(() => factory);
        services.AddSpool(configuration)
            .UsePublisherApiKey(publisherKey)
            .UseConsumerApiKey("worker", workerKey)
            .AddConsumer<SharedJob, SharedHandler>(DeliveryTarget.Queue("jobs"), options => options.CredentialName = "worker")
            .AddConsumer<SharedJob, SharedHandler>(DeliveryTarget.Subscription("events", "audit"),
                options => options.CredentialName = "worker");
        return services.BuildServiceProvider();
    }

    private static async Task<MessageContext<SharedJob>> ReadJobAsync(SharedObservations seen,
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

    internal sealed record SharedJob(int Id);

    internal sealed class SharedObservations
    {
        internal Channel<MessageContext<SharedJob>> Deliveries { get; } = Channel.CreateUnbounded<MessageContext<SharedJob>>();
        internal TaskCompletionSource ReleaseDrain { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    internal sealed class SharedHandler(SharedObservations observations) : IMessageHandler<SharedJob>
    {
        public async Task HandleAsync(MessageContext<SharedJob> context, CancellationToken cancellationToken)
        {
            await observations.Deliveries.Writer.WriteAsync(context, cancellationToken);
            if (context.Payload.Id == 1 && context.AttemptCount == 1)
                throw new InvalidOperationException("Exercise broker retry.");
            if (context.Payload.Id == 9)
                await observations.ReleaseDrain.Task.WaitAsync(cancellationToken);
        }
    }
}
