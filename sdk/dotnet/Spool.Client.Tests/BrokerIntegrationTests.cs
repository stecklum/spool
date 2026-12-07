using System.Diagnostics;
using System.Collections.Concurrent;
using System.Net;
using System.Security.Cryptography;
using System.Text.RegularExpressions;
using static Spool.Client.Tests.TestSupport;

namespace Spool.Client.Tests;

public sealed partial class BrokerIntegrationTests
{
    [BrokerFact]
    [Trait("Category", "Integration")]
    public async Task Sdk_completes_messaging_lifecycle_against_real_broker()
    {
        using var scratch = new TempDirectory();
        var bootstrapToken = Convert.ToHexStringLower(RandomNumberGenerator.GetBytes(32));
        var bootstrap = new BootstrapCredentialProvider(bootstrapToken);

        IssuedApiKey producerKey, consumerKey, peerKey;
        await using (var initial = await BrokerProcess.StartAsync(scratch.Path, bootstrapToken))
        {
            var admin = new SpoolAdministrationClient(initial.Address, bootstrap);
            Assert.Equal("demo", (await admin.CreateNamespaceAsync("demo")).Name);
            await admin.CreateNamespaceAsync("other");
            Assert.Equal("demo", (await admin.GetNamespaceAsync("demo")).Name);
            var first = await admin.ListNamespacesAsync(new(1));
            Assert.Equal("demo", first.NextAfter);
            Assert.Equal("other", Assert.Single((await admin.ListNamespacesAsync(new(1, first.NextAfter))).Items).Name);

            await admin.CreateQueueAsync("demo", "jobs");
            await admin.CreateQueueAsync("demo", "expired");
            await admin.CreateQueueAsync("other", "jobs");
            Assert.Equal(new[] { "expired", "jobs" }, (await admin.ListQueuesAsync("demo")).Items.Select(item => item.Name));
            await admin.CreateTopicAsync("demo", "events");
            Assert.Equal("events", Assert.Single((await admin.ListTopicsAsync("demo")).Items).Name);
            await admin.CreateSubscriptionAsync("demo", "events", new("audit", ["jobs.*"]));
            await admin.CreateSubscriptionAsync("demo", "events", new("report", ["jobs.*"]));
            Assert.Equal(2, (await admin.ListSubscriptionsAsync("demo", "events")).Count);
            producerKey = await admin.CreateApiKeyAsync("demo", "publisher");
            consumerKey = await admin.CreateApiKeyAsync("demo", "consumer");
            peerKey = await admin.CreateApiKeyAsync("demo", "peer");
            Assert.Equal(3, (await admin.ListApiKeysAsync("demo")).Items.Count);
            await initial.StopAsync();
        }

        string policyPath = System.IO.Path.Combine(scratch.Path, "authorization.toml");
        await File.WriteAllTextAsync(policyPath, """
            [[applications]]
            namespace = "demo"
            application = "publisher"
            publish = ["queue:jobs", "queue:expired", "topic:events"]

            [[applications]]
            namespace = "demo"
            application = "consumer"
            consume = ["queue:jobs", "subscription:events/audit", "subscription:events/report"]

            [[applications]]
            namespace = "demo"
            application = "peer"
            consume = ["queue:jobs"]
            """);
        await using var broker = await BrokerProcess.StartAsync(scratch.Path, bootstrapToken, policyPath);
        var administrator = new SpoolAdministrationClient(broker.Address, bootstrap);
        var producer = new SpoolClient(broker.Address, "demo", new ApiKeyCredentialProvider(producerKey.RevealApiKey()));
        var consumer = new SpoolClient(broker.Address, "demo", new ApiKeyCredentialProvider(consumerKey.RevealApiKey()));
        var peer = new SpoolClient(broker.Address, "demo", new ApiKeyCredentialProvider(peerKey.RevealApiKey()));
        var foreign = new SpoolClient(broker.Address, "other", new ApiKeyCredentialProvider(producerKey.RevealApiKey()));
        var installed = new SpoolClient(broker.Address, "demo", bootstrap);

        var created = await producer.PublishAsync(Publication("real-integration"));
        var existing = await producer.PublishAsync(Publication("real-integration"));
        Assert.Equal(PublishOutcome.Created, created.Outcome);
        Assert.Equal(created with { Outcome = PublishOutcome.Existing }, existing);
        await Assert.ThrowsAsync<SpoolForbiddenException>(() => foreign.PublishAsync(Publication()));
        await Assert.ThrowsAsync<SpoolForbiddenException>(() => consumer.PublishAsync(Publication()));
        await Assert.ThrowsAsync<SpoolForbiddenException>(() => producer.ReceiveAsync(Queue, new()));
        var leased = Assert.Single(await consumer.ReceiveAsync(Queue, new()));
        Assert.Equal(created.MessageId, leased.Message.MessageId);
        Assert.Equal(Payload, leased.Message.Payload.ToArray());
        Assert.Equal("request-1", leased.Message.CorrelationId);
        var renewed = await consumer.RenewAsync(leased.Lease);
        Assert.True(renewed.ExpiresAt >= leased.Lease.ExpiresAt);

        // Obtain the same lease handle at the same broker through another application identity.
        await Assert.ThrowsAsync<SpoolLeaseLostException>(() => peer.CompleteAsync(renewed));
        await consumer.AbandonAsync(renewed);
        var recovered = Assert.Single(await consumer.ReceiveAsync(Queue, new ReceiveOptions { Wait = TimeSpan.FromSeconds(4) }));
        Assert.Equal(leased.DeliveryId, recovered.DeliveryId);
        Assert.Equal(2ul, recovered.AttemptCount);
        await consumer.CompleteAsync(recovered.Lease);
        Assert.Empty(await consumer.ReceiveAsync(Queue, new()));

        using (var parent = new Activity("sdk-trace-test").SetIdFormat(ActivityIdFormat.W3C).Start())
        {
            var requests = new ConcurrentQueue<Activity>();
            using var listener = new ActivityListener
            {
                ShouldListenTo = source => source.Name == "System.Net.Http",
                Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
                ActivityStopped = activity =>
                {
                    if (activity.TraceId == parent.TraceId && activity.OperationName == "System.Net.Http.HttpRequestOut")
                        requests.Enqueue(activity);
                }
            };
            ActivitySource.AddActivityListener(listener);
            Assert.Empty(await consumer.ReceiveAsync(Queue, new ReceiveOptions { Wait = TimeSpan.FromMilliseconds(50) }));
            Assert.Empty(requests);
            Assert.Empty(await consumer.ReceiveAsync(Queue, new()));
            Assert.Single(requests);
        }

        var publisher = new MessagePublisher(producer);
        var eventReceipt = await publisher.PublishJsonAsync(PublishTarget.Topic("events"), "jobs.requested", new { jobId = 54 });
        Assert.Equal(2, eventReceipt.DeliveryCount);
        foreach (var subscription in new[] { "audit", "report" })
        {
            var delivery = Assert.Single(await consumer.ReceiveAsync(DeliveryTarget.Subscription("events", subscription), new()));
            Assert.Equal(eventReceipt.MessageId, delivery.Message.MessageId);
            Assert.Equal(PublishTarget.Topic("events"), delivery.Message.Target);
            await consumer.CompleteAsync(delivery.Lease);
        }

        var expired = await publisher.PublishAsync(PublishTarget.Queue("expired"), "jobs.requested", "text/plain",
            "will expire"u8.ToArray(), new PublishOptions { TimeToLive = TimeSpan.FromSeconds(1) });
        var untilExpiry = expired.AcceptedAt.AddSeconds(1.1) - DateTimeOffset.UtcNow;
        if (untilExpiry > TimeSpan.Zero)
            await Task.Delay(untilExpiry);
        var expiredQueue = DeliveryTarget.Queue("expired");
        Assert.Empty(await installed.ReceiveAsync(expiredQueue, new()));
        var letter = Assert.Single(await administrator.QueryDeadLettersAsync("demo", expiredQueue));
        Assert.Equal(expired.MessageId, letter.Message.MessageId);
        Assert.Equal("ttl_expired", letter.Reason);
        Assert.Equal(0ul, letter.AttemptCount);

        await administrator.RevokeApiKeyAsync("demo", producerKey.Info.KeyId);
        Assert.NotNull(Assert.Single((await administrator.ListApiKeysAsync("demo")).Items, key =>
            key.KeyId == producerKey.Info.KeyId).RevokedAt);
        await Assert.ThrowsAsync<SpoolAuthenticationException>(() => producer.PublishAsync(Publication()));
        await broker.StopAsync();
    }

    private sealed class BrokerFactAttribute : FactAttribute
    {
        public BrokerFactAttribute()
        {
            if (!(OperatingSystem.IsMacOS() || OperatingSystem.IsLinux()))
                Skip = "The process integration fixture uses POSIX signals.";
            else if (string.IsNullOrEmpty(Environment.GetEnvironmentVariable("SPOOL_INTEGRATION_BINARY")))
                Skip = "Set SPOOL_INTEGRATION_BINARY to the compiled spool binary.";
        }
    }

    private sealed class TempDirectory : IDisposable
    {
        internal string Path { get; } = Directory.CreateTempSubdirectory("spool-sdk-").FullName;
        public void Dispose() => Directory.Delete(Path, recursive: true);
    }

    private sealed class BrokerProcess(Process process, Uri address) : IAsyncDisposable
    {
        internal Uri Address { get; } = address;

        internal static async Task<BrokerProcess> StartAsync(
            string directory, string? bootstrap = null, string? policy = null, string? access = null, string? binary = null)
        {
            var binaryVariable = access is null ? "SPOOL_INTEGRATION_BINARY" : "SPOOL_AMQP_INTEGRATION_BINARY";
            binary = System.IO.Path.GetFullPath(binary ?? Environment.GetEnvironmentVariable(binaryVariable)!);
            var start = new ProcessStartInfo(binary)
            {
                WorkingDirectory = directory,
                UseShellExecute = false,
                RedirectStandardOutput = true,
                RedirectStandardError = true
            };
            foreach (var name in start.Environment.Keys.Where(name =>
                name.StartsWith("SPOOL_", StringComparison.Ordinal) || name.StartsWith("OTEL_", StringComparison.Ordinal)).ToArray())
                start.Environment.Remove(name);
            start.Environment["SPOOL_BIND_ADDR"] = "127.0.0.1:0";
            start.Environment["SPOOL_BROKER_DB"] = System.IO.Path.Combine(directory, "broker.db");
            if (bootstrap is not null)
                start.Environment["SPOOL_API_TOKEN"] = bootstrap;
            if (access is not null)
                start.Environment["SPOOL_AUTH_CONFIG"] = access;
            start.Environment["SPOOL_TELEMETRY"] = "off";
            start.Environment["RUST_LOG"] = "spool=info";
            start.Environment["NO_COLOR"] = "1";
            if (policy is not null)
                start.Environment["SPOOL_AUTHORIZATION_CONFIG"] = policy;

            var process = new Process { StartInfo = start, EnableRaisingEvents = true };
            var listening = new TaskCompletionSource<Uri>(TaskCreationOptions.RunContinuationsAsynchronously);
            process.OutputDataReceived += (_, line) =>
            {
                if (line.Data is { } output && output.Contains("broker listening", StringComparison.Ordinal))
                {
                    var address = Regex.Match(output, @"127\.0\.0\.1:[0-9]+");
                    if (address.Success)
                        listening.TrySetResult(new Uri($"http://{address.Value}"));
                }
            };
            process.ErrorDataReceived += (_, _) => { };
            process.Exited += (_, _) => listening.TrySetException(new InvalidOperationException("The test broker quit during startup."));
            bool started = false;
            try
            {
                started = process.Start();
                process.BeginOutputReadLine();
                process.BeginErrorReadLine();
                var address = await listening.Task.WaitAsync(TimeSpan.FromSeconds(15));
                return new BrokerProcess(process, address);
            }
            catch
            {
                if (started && !process.HasExited)
                {
                    process.Kill();
                    await process.WaitForExitAsync();
                }
                process.Dispose();
                throw;
            }
        }

        internal async Task StopAsync()
        {
            if (!process.HasExited)
            {
                using var signal = Process.Start(new ProcessStartInfo("/bin/kill")
                {
                    ArgumentList = { "-s", "INT", process.Id.ToString() },
                    UseShellExecute = false
                })!;
                await signal.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(0, signal.ExitCode);
            }
            await process.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds(15));
            Assert.Equal(0, process.ExitCode);
        }

        public async ValueTask DisposeAsync()
        {
            try
            {
                if (!process.HasExited)
                {
                    process.Kill();
                    await process.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds(5));
                }
            }
            finally { process.Dispose(); }
        }
    }
}
