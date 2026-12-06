using System.Diagnostics;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using Amqp;
using Amqp.Framing;
using Spool.Client.Amqp;
using static Spool.Client.Tests.TestSupport;
using HttpDeliveryTarget = Spool.Client.DeliveryTarget;

namespace Spool.Client.Tests;

public sealed partial class BrokerIntegrationTests
{
    private static readonly TimeSpan AmqpTimeout = TimeSpan.FromSeconds(5);

    [AmqpFact]
    [Trait("Category", "Integration")]
    public async Task Amqp_and_http_share_authorization_messages_and_lease_settlements()
    {
        await using var environment = await StartAmqpBrokerAsync();
        var (broker, scratch, certificate, port, _, _) = environment;
        Task<string> Ctl(params string[] args) => environment.Control(args);
        var (publisherKey, workerKey, _, factory) = await ConfigureAmqpBrokerAsync(
            scratch, Ctl, certificate);
        var producer = new SpoolClient(broker.Address, "demo", new ApiKeyCredentialProvider(publisherKey.Secret));
        var worker = new SpoolClient(broker.Address, "demo", new ApiKeyCredentialProvider(workerKey.Secret));
        Address Address(string? password) => new("127.0.0.1", port, password is null ? null : "spool", password,
            "/", "amqps");
        async Task<Connection> Connect(string? password)
        {
            using var timeout = new CancellationTokenSource(AmqpTimeout);
            return await factory.CreateAsync(Address(password), timeout.Token);
        }
        await Assert.ThrowsAnyAsync<AmqpException>(() => Connect("invalid"));
        await Assert.ThrowsAnyAsync<Exception>(() => Connect(null));

        string database = Path.Combine(scratch.Path, "broker.db");
        await VerifyAmqpSdkAsync(port, factory, publisherKey.Secret, workerKey.Secret, database);
        var publication = await Connect(publisherKey.Secret);
        var consumption = await Connect(workerKey.Secret);
        try
        {
            var publisher = new Session(publication);
            var consumer = new Session(consumption);
            var sender = new SenderLink(publisher, "publish-jobs", "queue:jobs");
            var denied = new SenderLink(publisher, "publish-private", "queue:private");
            await Assert.ThrowsAsync<AmqpException>(() => denied.SendAsync(BinaryMessage(), AmqpTimeout));

            await sender.SendAsync(BinaryMessage("amqp-dedup"), AmqpTimeout);
            await sender.SendAsync(BinaryMessage("amqp-dedup"), AmqpTimeout);
            var leased = Assert.Single(await worker.ReceiveAsync(Queue, new()));
            Assert.Equal(Payload, leased.Message.Payload.ToArray());
            Assert.Equal("amqp-correlation", leased.Message.CorrelationId);
            Assert.Equal("audit", Assert.Single(leased.Message.Headers, header => header.Name == "x-origin").Value);
            await worker.CompleteAsync(leased.Lease);
            Assert.Empty(await worker.ReceiveAsync(Queue, new()));

            var absoluteExpiry = BinaryMessage();
            absoluteExpiry.Properties.AbsoluteExpiryTime = DateTime.UtcNow.AddMinutes(1);
            var unsupportedExpiry = await Assert.ThrowsAsync<AmqpException>(() =>
                sender.SendAsync(absoluteExpiry, AmqpTimeout));
            Assert.Equal(ErrorCode.NotImplemented, unsupportedExpiry.Error.Condition);
            Assert.Empty(await worker.ReceiveAsync(Queue, new()));

            var malformed = new Message("unsupported AMQP value");
            await Assert.ThrowsAsync<AmqpException>(() => sender.SendAsync(malformed, AmqpTimeout));
            await Assert.ThrowsAsync<AmqpException>(() =>
                sender.SendAsync(BinaryMessage(payload: new byte[256 * 1024 + 1]), AmqpTimeout));
            await sender.SendAsync(BinaryMessage(payload: new byte[128 * 1024]), AmqpTimeout);
            var limited = new ReceiverLink(consumer, "bounded-message", new Attach
            {
                Source = new Source { Address = "queue:jobs" },
                MaxMessageSize = 1024
            }, null);
            limited.SetCredit(1, CreditMode.Manual);
            var tooLarge = await Assert.ThrowsAsync<AmqpException>(() => limited.ReceiveAsync(AmqpTimeout));
            Assert.Equal(ErrorCode.MessageSizeExceeded, tooLarge.Error.Condition);
            var fragmented = Assert.Single(await worker.ReceiveAsync(Queue, new()));
            Assert.Equal(128 * 1024, fragmented.Message.Payload.Length);
            Assert.Equal(1ul, fragmented.AttemptCount);
            await worker.CompleteAsync(fragmented.Lease);

            var receiver = new ReceiverLink(consumer, "consume-jobs", "queue:jobs");
            var httpReceipt = await producer.PublishAsync(Publication());
            // The unused AMQP link has no credit and leaves the delivery available to HTTP.
            var httpLease = Assert.Single(await worker.ReceiveAsync(Queue, new()));
            Assert.Equal(httpReceipt.MessageId, httpLease.Message.MessageId);
            await worker.CompleteAsync(httpLease.Lease);

            httpReceipt = await producer.PublishAsync(Publication());
            receiver.SetCredit(1, false);
            var item = Assert.IsType<Message>(await receiver.ReceiveAsync(AmqpTimeout));
            Assert.Equal(httpReceipt.MessageId, item.Properties.GetMessageId().ToString());
            receiver.Release(item);
            // Rejecting the following attempt introduces the normal retry delay. Its next
            // HTTP reservation proves release did not consume an attempt.
            receiver.SetCredit(1, false);
            item = Assert.IsType<Message>(await receiver.ReceiveAsync(AmqpTimeout));
            receiver.Reject(item);
            var retried = Assert.Single(await worker.ReceiveAsync(Queue,
                new ReceiveOptions { Wait = TimeSpan.FromSeconds(4) }));
            Assert.Equal(httpReceipt.MessageId, retried.Message.MessageId);
            Assert.Equal(2ul, retried.AttemptCount);
            await worker.CompleteAsync(retried.Lease);
            await receiver.CloseAsync().WaitAsync(AmqpTimeout);

            // Fill one recovery block before draining a queue that already has a ready delivery.
            await RunCommandAsync("sqlite3", database, """
                BEGIN IMMEDIATE;
                WITH RECURSIVE recovery(sequence) AS (
                    VALUES(1) UNION ALL SELECT sequence + 1 FROM recovery WHERE sequence < 32
                )
                INSERT INTO messages(namespace, target_kind, target_name, subject, content_type,
                    payload, headers_json, accepted_at_unix_ms)
                SELECT 'demo', 'queue', 'jobs', 'job.exhausted', 'application/octet-stream',
                    X'00', '{}', 1 FROM recovery;
                INSERT INTO deliveries(namespace, message_id, target_kind, target_name, state,
                    attempt_count, available_at_unix_ms)
                SELECT namespace, id, target_kind, target_name, 'available', 5, 1
                FROM messages
                WHERE namespace = 'demo' AND target_kind = 'queue' AND target_name = 'jobs'
                    AND subject = 'job.exhausted';
                COMMIT;
                """);
            httpReceipt = await producer.PublishAsync(Publication());
            var drain = new ReceiverLink(consumer, "drain-jobs", "queue:jobs");
            drain.SetCredit(2, CreditMode.Drain);
            item = Assert.IsType<Message>(await drain.ReceiveAsync(AmqpTimeout));
            Assert.Equal(httpReceipt.MessageId, item.Properties.GetMessageId().ToString());
            drain.Accept(item);
            Assert.Null(await drain.ReceiveAsync(TimeSpan.FromMilliseconds(250)));
            await drain.CloseAsync().WaitAsync(AmqpTimeout);

            var topic = new SenderLink(publisher, "publish-topic", "topic:events");
            await topic.SendAsync(BinaryMessage(), AmqpTimeout);
            var audit = new ReceiverLink(consumer, "consume-audit", "subscription:events/audit");
            audit.SetCredit(1, false);
            var eventMessage = Assert.IsType<Message>(await audit.ReceiveAsync(AmqpTimeout));
            audit.Accept(eventMessage);
            await audit.CloseAsync().WaitAsync(AmqpTimeout);
            var report = Assert.Single(await worker.ReceiveAsync(HttpDeliveryTarget.Subscription("events", "report"), new()));
            Assert.Equal(report.Message.MessageId, eventMessage.Properties.GetMessageId().ToString());
            await worker.CompleteAsync(report.Lease);
            await WaitForAuditCompletionAsync(database);
            Assert.Empty(await worker.ReceiveAsync(HttpDeliveryTarget.Subscription("events", "audit"), new()));

            httpReceipt = await producer.PublishAsync(Publication());
            var graceful = new ReceiverLink(consumer, "close-after-accept", "queue:jobs");
            graceful.SetCredit(1, CreditMode.Manual);
            var accepted = Assert.IsType<Message>(await graceful.ReceiveAsync(AmqpTimeout));
            Assert.Equal(httpReceipt.MessageId, accepted.Properties.GetMessageId().ToString());

            httpReceipt = await producer.PublishAsync(Publication());
            var lost = new ReceiverLink(consumer, "disconnect-with-lease", "queue:jobs");
            lost.SetCredit(1, false);
            item = Assert.IsType<Message>(await lost.ReceiveAsync(AmqpTimeout));
            Assert.Equal(httpReceipt.MessageId, item.Properties.GetMessageId().ToString());
            graceful.Accept(accepted);
            await consumption.CloseAsync().WaitAsync(AmqpTimeout);
            Assert.Empty(await worker.ReceiveAsync(Queue, new()));

            await Ctl("api-key", "revoke", "--namespace", "demo", "--id", publisherKey.Id);
            await Assert.ThrowsAsync<AmqpException>(() => sender.SendAsync(BinaryMessage(), AmqpTimeout));
            Assert.Empty(await worker.ReceiveAsync(Queue, new()));
        }
        finally
        {
            await publication.CloseAsync().WaitAsync(AmqpTimeout);
            await consumption.CloseAsync().WaitAsync(AmqpTimeout);
        }
        await broker.StopAsync();
        Assert.Equal("worker|1", (await RunCommandAsync("sqlite3", database,
            "PRAGMA query_only = ON; SELECT lease_owner_application, attempt_count FROM deliveries WHERE state = 'leased'")).Trim());
    }

    private static async Task<AmqpEnvironment> StartAmqpBrokerAsync(string? binary = null)
    {
        var scratch = new TempDirectory();
        using var rsa = RSA.Create(2048);
        var request = new CertificateRequest("CN=spool-test", rsa, HashAlgorithmName.SHA256,
            RSASignaturePadding.Pkcs1);
        var names = new SubjectAlternativeNameBuilder();
        names.AddIpAddress(IPAddress.Loopback);
        request.CertificateExtensions.Add(names.Build());
        var certificate = request.CreateSelfSigned(DateTimeOffset.UtcNow.AddMinutes(-1), DateTimeOffset.UtcNow.AddHours(1));
        try
        {
            string certPath = Path.Combine(scratch.Path, "tls.crt");
            string keyPath = Path.Combine(scratch.Path, "tls.key");
            string configPath = Path.Combine(scratch.Path, "access.toml");
            string socket = Path.Combine(scratch.Path, "control.sock");
            int port = GetLoopbackPort();
            await File.WriteAllTextAsync(certPath, certificate.ExportCertificatePem());
            await File.WriteAllTextAsync(keyPath, rsa.ExportPkcs8PrivateKeyPem());
            string uid = (await RunCommandAsync("/usr/bin/id", "-u")).Trim();
            await File.WriteAllTextAsync(configPath, $"""
                version = 1

                [data.api_keys]
                enabled = true
                max_ttl = "1h"

                [control]
                socket = "{socket}"
                allowed_uids = [{uid}]

                [amqp]
                bind_addr = "127.0.0.1:{port}"
                tls_cert_file = "{certPath}"
                tls_key_file = "{keyPath}"
                """);
            binary ??= Environment.GetEnvironmentVariable("SPOOL_AMQP_INTEGRATION_BINARY")!;
            string control = Path.Combine(Path.GetDirectoryName(Path.GetFullPath(binary))!, "spoolctl");
            var broker = await BrokerProcess.StartAsync(scratch.Path, access: configPath, binary: binary);
            return new AmqpEnvironment(broker, scratch, certificate, port, control, socket);
        }
        catch
        {
            certificate.Dispose();
            scratch.Dispose();
            throw;
        }
    }

    private sealed record AmqpEnvironment(BrokerProcess Broker, TempDirectory Directory, X509Certificate2 Certificate,
        int Port, string ControlBinary, string Socket) : IAsyncDisposable
    {
        internal Task<string> Control(params string[] args) => RunCommandAsync(ControlBinary, ["--socket", Socket, ..args]);

        public async ValueTask DisposeAsync()
        {
            try { await Broker.DisposeAsync(); }
            finally
            {
                Certificate.Dispose();
                Directory.Dispose();
            }
        }
    }

    private static async Task<((string Id, string Secret) Publisher, (string Id, string Secret) Worker,
        string Policy, ConnectionFactory Factory)> ConfigureAmqpBrokerAsync(TempDirectory scratch,
        Func<string[], Task<string>> ctl, X509Certificate2 certificate)
    {
        Task<string> Ctl(params string[] args) => ctl(args);

        await Ctl("namespace", "create", "demo");
        await Ctl("queue", "create", "--namespace", "demo", "jobs");
        await Ctl("queue", "create", "--namespace", "demo", "private");
        await Ctl("queue", "create", "--namespace", "demo", "sdk-amqp");
        await Ctl("topic", "create", "--namespace", "demo", "events");
        await Ctl("topic", "create", "--namespace", "demo", "metrics");
        await Ctl("subscription", "create", "--namespace", "demo", "--topic", "events", "audit", "--filter", "job.*");
        await Ctl("subscription", "create", "--namespace", "demo", "--topic", "events", "report", "--filter", "job.*");
        await Ctl("subscription", "create", "--namespace", "demo", "--topic", "metrics", "audit", "--filter", "job.*");
        string policy = Path.Combine(scratch.Path, "policy.toml");
        await File.WriteAllTextAsync(policy, """
            version = 1

            [[applications]]
            namespace = "demo"
            application = "publisher"
            publish = ["queue:jobs", "queue:sdk-amqp", "topic:events", "topic:metrics"]

            [[applications]]
            namespace = "demo"
            application = "worker"
            consume = ["queue:jobs", "queue:sdk-amqp", "subscription:events/audit", "subscription:events/report", "subscription:metrics/audit"]
            """);
        await Ctl("policy", "apply", "--file", policy);
        async Task<(string Id, string Secret)> Issue(string application)
        {
            string path = Path.Combine(scratch.Path, application + ".key");
            string id = await Ctl("api-key", "issue", "--namespace", "demo", "--application", application,
                "--ttl", "30m", "--secret-out", path);
            return (id.Trim(), (await File.ReadAllTextAsync(path)).Trim());
        }
        var factory = new ConnectionFactory();
        factory.SSL.RemoteCertificateValidationCallback = (_, peer, _, errors) =>
            peer is not null && peer.GetCertHashString() == certificate.GetCertHashString()
            && (errors & SslPolicyErrors.RemoteCertificateNameMismatch) == 0;
        return (await Issue("publisher"), await Issue("worker"), policy, factory);
    }

    private static async Task VerifyAmqpSdkAsync(int port, ConnectionFactory factory,
        string publisherKey, string workerKey, string database)
    {
        var address = new Uri($"amqps://127.0.0.1:{port}");
        await using var publisher = new SpoolAmqpPublisher(address, new ApiKeyCredentialProvider(publisherKey), factory);
        var target = PublishTarget.Queue("sdk-amqp");
        PublishMessage PublicationWith(byte[] bytes) => new()
        {
            Target = target,
            Subject = "job.sdk",
            ContentType = "application/octet-stream",
            Payload = bytes,
            DeduplicationKey = "sdk-amqp-publish",
            CorrelationId = "sdk-correlation",
            Headers = [new MessageHeader("x-origin", "sdk")],
            TimeToLive = TimeSpan.FromMinutes(1)
        };

        await using var defaultTrust = new SpoolAmqpPublisher(address, new ApiKeyCredentialProvider(publisherKey));
        var untrusted = await Assert.ThrowsAsync<SpoolAmqpException>(() => defaultTrust.PublishAsync(PublicationWith(Payload)));
        Assert.Equal(SpoolFailureOutcome.NotSubmitted, untrusted.Outcome);

        await publisher.PublishAsync(PublicationWith(Payload));
        await publisher.PublishAsync(PublicationWith(Payload));
        var rejected = await Assert.ThrowsAsync<SpoolAmqpException>(() => publisher.PublishAsync(PublicationWith([0])));
        Assert.Equal(SpoolFailureOutcome.Rejected, rejected.Outcome);
        Assert.Equal("amqp:precondition-failed", rejected.Condition);

        using var stop = new CancellationTokenSource(AmqpTimeout);
        var received = new TaskCompletionSource<SpoolAmqpDelivery>(TaskCreationOptions.RunContinuationsAsynchronously);
        var consumer = new SpoolAmqpConsumer(address, new ApiKeyCredentialProvider(workerKey),
            HttpDeliveryTarget.Queue("sdk-amqp"), factory);
        var run = consumer.RunAsync((delivery, _) =>
        {
            received.TrySetResult(delivery);
            return ValueTask.FromResult(SpoolAmqpDisposition.Accept);
        }, stop.Token);
        try
        {
            var delivery = await received.Task.WaitAsync(stop.Token);
            Assert.Equal(Payload, delivery.Payload.ToArray());
            Assert.Equal("job.sdk", delivery.Subject);
            Assert.Equal("sdk-correlation", delivery.CorrelationId);
            Assert.Equal(new MessageHeader("x-origin", "sdk"), Assert.Single(delivery.Headers));
            Assert.Equal(1ul, delivery.AttemptCount);

            using var timeout = new CancellationTokenSource(AmqpTimeout);
            while ((await RunCommandAsync("sqlite3", "-readonly", database,
                "SELECT state FROM deliveries WHERE target_name = 'sdk-amqp'")).Trim() != "completed")
                await Task.Delay(TimeSpan.FromMilliseconds(50), timeout.Token);
        }
        finally
        {
            await stop.CancelAsync();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => run);
        }
    }

    private static async Task WaitForAuditCompletionAsync(string database)
    {
        using var deadline = new CancellationTokenSource(AmqpTimeout);
        while (true)
        {
            string value = await RunCommandAsync("sqlite3", "-readonly", database,
                "SELECT state FROM deliveries WHERE subscription_name = 'audit'");
            if (value.Trim() == "completed")
                return;
            await Task.Delay(TimeSpan.FromMilliseconds(50), deadline.Token);
        }
    }

    private static Message BinaryMessage(string? deduplicationKey = null, byte[]? payload = null)
    {
        var message = new Message
        {
            BodySection = new Data { Binary = payload ?? Payload },
            Properties = new Properties { Subject = "job.requested", ContentType = "application/octet-stream", CorrelationId = "amqp-correlation" },
            ApplicationProperties = new ApplicationProperties()
        };
        message.ApplicationProperties["x-origin"] = "audit";
        if (deduplicationKey is not null)
            message.ApplicationProperties["spool-deduplication-key"] = deduplicationKey;
        return message;
    }

    private static int GetLoopbackPort()
    {
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        try { return ((IPEndPoint)listener.LocalEndpoint).Port; }
        finally { listener.Stop(); }
    }

    private static async Task<string> RunCommandAsync(string executable, params string[] arguments)
    {
        var start = new ProcessStartInfo(executable)
        {
            UseShellExecute = false,
            RedirectStandardOutput = true,
            RedirectStandardError = true
        };
        foreach (var argument in arguments)
            start.ArgumentList.Add(argument);
        using var process = Process.Start(start)!;
        var output = process.StandardOutput.ReadToEndAsync();
        var error = process.StandardError.ReadToEndAsync();
        using var deadline = new CancellationTokenSource(AmqpTimeout);
        try
        {
            await process.WaitForExitAsync(deadline.Token);
        }
        catch (OperationCanceledException)
        {
            if (!process.HasExited)
                process.Kill();
            await process.WaitForExitAsync();
            throw;
        }
        Assert.True(process.ExitCode == 0, await error);
        return await output;
    }

    private sealed class AmqpFactAttribute : FactAttribute
    {
        public AmqpFactAttribute()
        {
            if (!(OperatingSystem.IsMacOS() || OperatingSystem.IsLinux()))
                Skip = "The broker control socket requires Unix.";
            else if (string.IsNullOrEmpty(Environment.GetEnvironmentVariable("SPOOL_AMQP_INTEGRATION_BINARY")))
                Skip = "Set SPOOL_AMQP_INTEGRATION_BINARY to the broker built with experimental-amqp.";
        }
    }
}
