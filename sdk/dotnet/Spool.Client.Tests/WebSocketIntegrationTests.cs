using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Net.WebSockets;
using System.Security.Cryptography.X509Certificates;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Http.Features;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Spool.Client.Protocol;
using AmqpFactory = Amqp.ConnectionFactory;
using static Spool.Client.Tests.TestSupport;

namespace Spool.Client.Tests;

public sealed partial class BrokerIntegrationTests
{
    [Fact]
    public void WebSocket_registration_requires_a_secure_data_endpoint_and_derives_its_control_origin()
    {
        var options = new SpoolOptions { Transport = SpoolTransport.AmqpWebSockets };
        foreach (var address in new[]
        {
            "ws://127.0.0.1/amqp", "https://example.test/amqp", "amqps://example.test",
            "wss://example.test", "wss://example.test/other", "wss://example.test:0/amqp",
            "wss://example.test/ignored/../amqp", "wss://user@example.test/amqp",
            "wss://example.test/amqp?key=value", "wss://example.test/amqp#fragment"
        })
        {
            options.BaseAddress = new(address);
            Assert.Throws<ArgumentException>(() => SpoolTransportSettings.Validate(options));
        }
        options.BaseAddress = new("wss://example.test/amqp");
        Assert.Equal(new Uri("https://example.test/"), SpoolTransportSettings.Validate(options).ControlAddress);
        options.BaseAddress = new("wss://example.test:8443/amqp");
        var settings = SpoolTransportSettings.Validate(options);
        Assert.Equal(new Uri("https://example.test:8443/"), settings.ControlAddress);
        Assert.Throws<ArgumentException>(() => settings.ConfigureConsumer(consumer => consumer.MaxConcurrency = 2));
        options.AmqpControlAddress = new("https://another.example.test");
        Assert.Throws<ArgumentException>(() => SpoolTransportSettings.Validate(options));
    }

    [AmqpFact]
    [Trait("Category", "Integration")]
    public async Task WebSocket_route_is_disabled_by_default_and_the_sdk_reports_the_upgrade_status()
    {
        await using var environment = await StartAmqpBrokerAsync();
        var (broker, scratch, certificate, _, _, _) = environment;
        var (producer, worker, _, factory) = await ConfigureAmqpBrokerAsync(scratch, environment.Control, certificate);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        await using var proxy = CreateTlsProxy(broker, certificate);
        await proxy.StartAsync(deadline.Token);
        var address = new UriBuilder(proxy.Urls.Single()) { Scheme = "wss", Path = "/amqp" }.Uri;
        await using var app = WebSocketApplication(address, factory, producer.Secret, worker.Secret);
        var error = await Assert.ThrowsAsync<SpoolProtocolException>(() => app.GetRequiredService<MessagePublisher>()
            .PublishJsonAsync(PublishTarget.Queue("jobs"), "job.disabled", new TestJob(80), cancellationToken: deadline.Token));
        Assert.Equal(SpoolFailureOutcome.NotSubmitted, error.Outcome);
        Assert.Contains("HTTP 404", error.Message);
        Assert.DoesNotContain(producer.Secret, error.Message);

        var consumer = Assert.IsAssignableFrom<BackgroundService>(Assert.Single(app.GetServices<IHostedService>()));
        await consumer.StartAsync(deadline.Token);
        try
        {
            var failure = await Assert.ThrowsAsync<SpoolProtocolException>(() => consumer.ExecuteTask!.WaitAsync(deadline.Token));
            Assert.Equal(SpoolFailureOutcome.ReadFailed, failure.Outcome);
            Assert.Equal(HttpStatusCode.NotFound, failure.StatusCode);
            Assert.Contains("HTTP 404", failure.Message);
        }
        finally
        {
            await consumer.StopAsync(deadline.Token);
        }
    }

    [AmqpFact]
    [Trait("Category", "Integration")]
    public async Task WebSocket_consumer_bounds_forbidden_upgrades_even_among_temporary_failures()
    {
        await using var environment = await StartAmqpBrokerAsync(native: false, webSockets: true);
        var (_, scratch, certificate, _, _, _) = environment;
        var (producer, worker, _, factory) = await ConfigureAmqpBrokerAsync(scratch, environment.Control, certificate);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        var ct = deadline.Token;
        var clock = new TestClock();
        var attempts = 0;
        await using var proxy = CreateTlsServer(certificate);
        proxy.Run(context =>
        {
            context.Response.StatusCode = Interlocked.Increment(ref attempts) switch
            {
                1 => 502,
                3 => 503,
                _ => 403
            };
            return Task.CompletedTask;
        });
        await proxy.StartAsync(ct);
        var endpoint = new UriBuilder(proxy.Urls.Single()) { Scheme = "wss", Path = "/amqp" }.Uri;
        await using var app = BuildApplication("AmqpWebSockets", endpoint, null, factory, producer.Secret, worker.Secret,
            onlyTarget: Queue, configure: services => services.AddSingleton<TimeProvider>(clock));
        var consumer = Assert.IsAssignableFrom<BackgroundService>(Assert.Single(app.GetServices<IHostedService>()));
        await consumer.StartAsync(ct);
        try
        {
            // Two temporary failures and six retries for 403 before the terminal response.
            foreach (var ms in new[] { 250, 500, 1000, 2000, 4000, 4000, 4000, 4000 })
            {
                await clock.WaitForTimerAsync(delay => delay.TotalMilliseconds >= ms && delay.TotalMilliseconds <= ms + 50);
                clock.Advance(5);
            }
            var error = await Assert.ThrowsAsync<SpoolProtocolException>(() => consumer.ExecuteTask!.WaitAsync(ct));
            Assert.Equal(SpoolFailureOutcome.ReadFailed, error.Outcome);
            Assert.Equal(HttpStatusCode.Forbidden, error.StatusCode);
            Assert.Contains("HTTP 403", error.Message);
            Assert.DoesNotContain(worker.Secret, error.Message);
            Assert.Equal(9, Volatile.Read(ref attempts));
        }
        finally
        {
            await consumer.StopAsync(ct);
        }
    }

    [AmqpFact]
    [Trait("Category", "Integration")]
    public async Task WebSocket_consumer_shutdown_cancels_the_forbidden_retry_delay()
    {
        await using var environment = await StartAmqpBrokerAsync(native: false, webSockets: true);
        var (_, scratch, certificate, _, _, _) = environment;
        var (producer, worker, _, factory) = await ConfigureAmqpBrokerAsync(scratch, environment.Control, certificate);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var ct = deadline.Token;
        var clock = new TestClock();
        var attempts = 0;
        await using var proxy = CreateTlsServer(certificate);
        proxy.Run(context =>
        {
            Interlocked.Increment(ref attempts);
            context.Response.StatusCode = 403;
            return Task.CompletedTask;
        });
        await proxy.StartAsync(ct);
        var endpoint = new UriBuilder(proxy.Urls.Single()) { Scheme = "wss", Path = "/amqp" }.Uri;
        await using var app = BuildApplication("AmqpWebSockets", endpoint, null, factory, producer.Secret, worker.Secret,
            onlyTarget: Queue, configure: services => services.AddSingleton<TimeProvider>(clock));
        var consumer = Assert.IsAssignableFrom<BackgroundService>(Assert.Single(app.GetServices<IHostedService>()));
        await consumer.StartAsync(ct);
        await clock.WaitForTimerAsync(delay => delay.TotalMilliseconds is >= 250 and <= 300);
        await consumer.StopAsync(ct);
        await consumer.ExecuteTask!.WaitAsync(ct);
        Assert.Equal(1, Volatile.Read(ref attempts));
    }

    [AmqpFact]
    [Trait("Category", "Integration")]
    public async Task WebSocket_consumer_recovers_on_startup_and_gets_a_fresh_retry_budget_after_reconnect()
    {
        await using var environment = await StartAmqpBrokerAsync(native: false, webSockets: true);
        var (broker, scratch, certificate, _, _, _) = environment;
        var (producer, worker, _, factory) = await ConfigureAmqpBrokerAsync(scratch, environment.Control, certificate);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(40));
        var ct = deadline.Token;
        using var restart = new CancellationTokenSource();

        async Task FirstConnection(Stream source, Stream destination, CancellationToken stop)
        {
            using var forwarding = CancellationTokenSource.CreateLinkedTokenSource(stop, restart.Token);
            await source.CopyToAsync(destination, forwarding.Token);
        }

        // Seven 403s across two outages. Each outage fits the per-connection budget.
        var attempts = 0;
        await using var proxy = CreateTlsProxy(broker, certificate, FirstConnection, () =>
            Interlocked.Increment(ref attempts) switch
            {
                1 or 2 or 3 or 4 => 403,
                6 => 502,
                7 or 8 or 9 => 403,
                _ => null
            });
        await proxy.StartAsync(ct);
        var endpoint = new UriBuilder(proxy.Urls.Single()) { Scheme = "wss", Path = "/amqp" }.Uri;
        await using var app = WebSocketApplication(endpoint, factory, producer.Secret, worker.Secret);
        var consumer = Assert.IsAssignableFrom<BackgroundService>(Assert.Single(app.GetServices<IHostedService>()));
        var http = new MessagePublisher(new SpoolClient(broker.Address, "demo", new ApiKeyCredentialProvider(producer.Secret)));

        async Task ConfirmDeliveryAsync(int job)
        {
            var published = await http.PublishJsonAsync(PublishTarget.Queue("jobs"), "job.restart", new TestJob(job),
                cancellationToken: ct);
            var received = await ReadJobAsync(app.GetRequiredService<Observations>(), job, 1, ct);
            Assert.Equal(published.MessageId, received.MessageId);
            await WaitForCompletionAsync(Path.Combine(scratch.Path, "broker.db"), received.DeliveryId, ct);
        }

        await consumer.StartAsync(ct);
        try
        {
            await ConfirmDeliveryAsync(83);
            Assert.Equal(5, Volatile.Read(ref attempts));
            await restart.CancelAsync();
            await ConfirmDeliveryAsync(84);
            Assert.Equal(10, Volatile.Read(ref attempts));
            Assert.False(consumer.ExecuteTask!.IsCompleted);
        }
        finally
        {
            await consumer.StopAsync(ct);
        }
    }

    [AmqpFact]
    [Trait("Category", "Integration")]
    public async Task WebSocket_publisher_closes_before_sasl_if_the_server_changes_the_subprotocol_case()
    {
        await using var environment = await StartAmqpBrokerAsync(native: false, webSockets: true);
        var (_, scratch, certificate, _, _, _) = environment;
        var (producer, worker, _, factory) = await ConfigureAmqpBrokerAsync(scratch, environment.Control, certificate);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        var ct = deadline.Token;
        var firstFrame = new TaskCompletionSource<WebSocketMessageType>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var proxy = CreateTlsServer(certificate);
        proxy.UseWebSockets();
        proxy.Run(async context =>
        {
            using var socket = await context.WebSockets.AcceptWebSocketAsync("AMQP");
            var frame = await socket.ReceiveAsync(new ArraySegment<byte>(new byte[128]), ct);
            firstFrame.SetResult(frame.MessageType);
            await socket.CloseOutputAsync(WebSocketCloseStatus.NormalClosure, null, ct);
        });
        await proxy.StartAsync(ct);
        var endpoint = new UriBuilder(proxy.Urls.Single()) { Scheme = "wss", Path = "/amqp" }.Uri;
        await using var app = WebSocketApplication(endpoint, factory, producer.Secret, worker.Secret);
        var error = await Assert.ThrowsAsync<SpoolProtocolException>(() => app.GetRequiredService<MessagePublisher>()
            .PublishJsonAsync(PublishTarget.Queue("jobs"), "job.protocol", new TestJob(80), cancellationToken: ct));
        Assert.Equal(SpoolFailureOutcome.NotSubmitted, error.Outcome);
        Assert.Contains("HTTP 101", error.Message);
        Assert.Equal(WebSocketMessageType.Close, await firstFrame.Task.WaitAsync(ct));
    }

    [AmqpFact]
    [Trait("Category", "Integration")]
    public async Task WebSocket_consumer_recovers_when_the_proxy_stops_forwarding_without_closing()
    {
        await using var environment = await StartAmqpBrokerAsync(native: false, webSockets: true);
        var (broker, scratch, certificate, _, _, _) = environment;
        var (producer, worker, _, factory) = await ConfigureAmqpBrokerAsync(scratch, environment.Control, certificate);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(90));
        var ct = deadline.Token;
        var stall = false;
        var blocked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        async Task FirstConnection(Stream source, Stream destination, CancellationToken stop)
        {
            var buffer = new byte[8192];
            int count;
            while ((count = await source.ReadAsync(buffer, stop)) > 0)
            {
                if (Volatile.Read(ref stall))
                {
                    blocked.TrySetResult();
                    await release.Task.WaitAsync(stop);
                    return;
                }
                await destination.WriteAsync(buffer.AsMemory(0, count), stop);
            }
        }

        await using var proxy = CreateTlsProxy(broker, certificate, FirstConnection);
        await proxy.StartAsync(ct);
        var endpoint = new UriBuilder(proxy.Urls.Single()) { Scheme = "wss", Path = "/amqp" }.Uri;
        await using var app = WebSocketApplication(endpoint, factory, producer.Secret, worker.Secret);
        var consumer = Assert.Single(app.GetServices<IHostedService>());
        var http = new MessagePublisher(new SpoolClient(broker.Address, "demo", new ApiKeyCredentialProvider(producer.Secret)));
        var seen = app.GetRequiredService<Observations>();
        var db = Path.Combine(scratch.Path, "broker.db");
        await consumer.StartAsync(ct);
        try
        {
            await http.PublishJsonAsync(PublishTarget.Queue("jobs"), "job.first", new TestJob(71), cancellationToken: ct);
            var first = await ReadJobAsync(seen, 71, 1, ct);
            await WaitForCompletionAsync(db, first.DeliveryId, ct);
            Volatile.Write(ref stall, true);
            var next = await http.PublishJsonAsync(PublishTarget.Queue("jobs"), "job.next", new TestJob(72), cancellationToken: ct);
            await blocked.Task.WaitAsync(ct);
            var recovered = await seen.Deliveries.Reader.ReadAsync(ct);
            Assert.Equal(next.MessageId, recovered.MessageId);
            await WaitForCompletionAsync(db, recovered.DeliveryId, ct);
        }
        finally
        {
            release.TrySetResult();
            await consumer.StopAsync(ct);
        }
    }

    [AmqpFact]
    [Trait("Category", "Integration")]
    public async Task WebSocket_only_broker_uses_the_same_publisher_consumer_and_confirmed_settlement()
    {
        await using var environment = await StartAmqpBrokerAsync(native: false, webSockets: true);
        var (broker, scratch, certificate, _, _, _) = environment;
        var (producer, worker, _, factory) = await ConfigureAmqpBrokerAsync(scratch, environment.Control, certificate);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = deadline.Token;
        await using var proxy = CreateTlsProxy(broker, certificate);
        await proxy.StartAsync(ct);
        var endpoint = new UriBuilder(proxy.Urls.Single()) { Scheme = "wss", Path = "/amqp" }.Uri;
        var target = PublishTarget.Queue("jobs");
        var db = Path.Combine(scratch.Path, "broker.db");
        await using var untrusted = WebSocketApplication(endpoint, null, producer.Secret, worker.Secret);
        var tls = await Assert.ThrowsAsync<SpoolProtocolException>(() => untrusted.GetRequiredService<MessagePublisher>()
            .PublishJsonAsync(target, "job.tls", new TestJob(80), cancellationToken: ct));
        Assert.Equal(SpoolFailureOutcome.NotSubmitted, tls.Outcome);
        await using var denied = WebSocketApplication(endpoint, factory, ApiKey, worker.Secret);
        var sasl = await Assert.ThrowsAsync<SpoolForbiddenException>(() => denied.GetRequiredService<MessagePublisher>()
            .PublishJsonAsync(target, "job.auth", new TestJob(80), cancellationToken: ct));
        Assert.Equal(SpoolFailureOutcome.NotSubmitted, sasl.Outcome);
        await using var app = WebSocketApplication(endpoint, factory, producer.Secret, worker.Secret);
        var publisher = app.GetRequiredService<MessagePublisher>();
        var options = new PublishOptions { DeduplicationKey = "wss-job", OrderingKey = "order:42" };
        // The payload must cross the 64 KiB AMQP frame boundary in both directions.
        var job = new { Padding = new string('x', 192 * 1024), Id = 81 };
        var first = await publisher.PublishJsonAsync(target, "job.first", job, options, ct);
        var http = new MessagePublisher(new SpoolClient(broker.Address, "demo", new ApiKeyCredentialProvider(producer.Secret)));
        var replay = await http.PublishJsonAsync(target, "job.first", job, options, ct);
        Assert.Equal(first with { Outcome = PublishOutcome.Existing }, replay);
        var fanout = await publisher.PublishJsonAsync(PublishTarget.Topic("events"), "job.fanout", new TestJob(82),
            cancellationToken: ct);
        Assert.Equal(2, fanout.DeliveryCount);

        var consumer = Assert.Single(app.GetServices<IHostedService>());
        await consumer.StartAsync(ct);
        try
        {
            var seen = app.GetRequiredService<Observations>();
            var received = await ReadJobAsync(seen, 81, 1, ct);
            Assert.Equal(first.MessageId, received.MessageId);
            await WaitForCompletionAsync(db, received.DeliveryId, ct);
            var rejected = await http.PublishJsonAsync(target, "job.invalid", new TestJob(-82), cancellationToken: ct);
            var dead = await ReadJobAsync(seen, -82, 1, ct);
            Assert.Equal(rejected.MessageId, dead.MessageId);
            Assert.Equal("dead_lettered|consumer_rejected", (await RunCommandAsync("sqlite3", "-readonly", db,
                $"SELECT state,dead_letter_reason FROM deliveries WHERE id={long.Parse(dead.DeliveryId)}")).Trim());
        }
        finally
        {
            await consumer.StopAsync(ct);
        }
    }

    [AmqpFact]
    [Trait("Category", "Integration")]
    public async Task WebSocket_proxy_preserves_origin_and_query_for_the_broker_to_reject()
    {
        await using var environment = await StartAmqpBrokerAsync(native: false, webSockets: true);
        var (broker, scratch, certificate, _, _, _) = environment;
        var (_, _, _, factory) = await ConfigureAmqpBrokerAsync(scratch, environment.Control, certificate);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        await using var proxy = CreateTlsProxy(broker, certificate);
        await proxy.StartAsync(deadline.Token);
        var endpoint = new UriBuilder(proxy.Urls.Single()) { Scheme = "wss", Path = "/amqp" };
        async Task ExpectFailure(HttpStatusCode expected, string? origin = null)
        {
            using var socket = new ClientWebSocket();
            socket.Options.RemoteCertificateValidationCallback = factory.SSL.RemoteCertificateValidationCallback;
            socket.Options.AddSubProtocol("amqp");
            socket.Options.CollectHttpResponseDetails = true;
            if (origin is not null)
                socket.Options.SetRequestHeader("Origin", origin);
            await Assert.ThrowsAsync<WebSocketException>(() => socket.ConnectAsync(endpoint.Uri, deadline.Token));
            Assert.Equal(expected, socket.HttpStatusCode);
        }

        await ExpectFailure(HttpStatusCode.Forbidden, "https://example.test");
        endpoint.Query = "probe=1";
        await ExpectFailure(HttpStatusCode.BadRequest);
    }

    [AmqpFact]
    [Trait("Category", "Integration")]
    public async Task WebSocket_upgrade_checks_the_binding_and_shares_handshake_slots_with_native_amqp()
    {
        await using var environment = await StartAmqpBrokerAsync(webSockets: true);
        var (broker, _, certificate, port, _, _) = environment;
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        var ct = deadline.Token;
        var endpoint = new UriBuilder(broker.Address) { Scheme = "ws", Path = "/amqp" }.Uri;

        // Simulate the trusted proxy on the isolated loopback hop. No credentials are sent.
        static ClientWebSocket Upgrade(string protocol = "amqp", string? forwardedProto = "https")
        {
            var socket = new ClientWebSocket();
            socket.Options.CollectHttpResponseDetails = true;
            socket.Options.AddSubProtocol(protocol);
            if (forwardedProto is not null)
                socket.Options.SetRequestHeader("X-Forwarded-Proto", forwardedProto);
            return socket;
        }

        async Task ExpectFailure(ClientWebSocket socket, HttpStatusCode expected)
        {
            using (socket)
            {
                await Assert.ThrowsAsync<WebSocketException>(() => socket.ConnectAsync(endpoint, ct));
                Assert.Equal(expected, socket.HttpStatusCode);
            }
        }

        await ExpectFailure(Upgrade(forwardedProto: null), HttpStatusCode.Forbidden);
        await ExpectFailure(Upgrade(forwardedProto: "ws"), HttpStatusCode.Forbidden);
        await ExpectFailure(Upgrade("AMQP"), HttpStatusCode.BadRequest);

        using var native = new TcpClient();
        await native.ConnectAsync(IPAddress.Loopback, port, ct);
        await using var tls = new SslStream(native.GetStream(), false, (_, peer, _, errors) =>
            peer?.GetCertHashString() == certificate.GetCertHashString()
            && (errors & SslPolicyErrors.RemoteCertificateNameMismatch) == 0);
        await tls.AuthenticateAsClientAsync(new SslClientAuthenticationOptions { TargetHost = "127.0.0.1" }, ct);
        // Exercise the binary AMQP handshake below with a TLS WebSocket proxy's scheme.
        var sockets = Enumerable.Range(0, 7)
            .Select(i => Upgrade(forwardedProto: i == 0 ? "wss" : "https")).ToArray();
        try
        {
            foreach (var socket in sockets)
                await socket.ConnectAsync(endpoint, ct);
            await ExpectFailure(Upgrade(), HttpStatusCode.ServiceUnavailable);

            var peer = sockets[0];
            Assert.Equal("amqp", peer.SubProtocol);
            var sasl = "AMQP\u0003\u0001\0\0"u8.ToArray();
            await peer.SendAsync(sasl.AsMemory(0, 3), WebSocketMessageType.Binary, false, ct);
            await peer.SendAsync(sasl.AsMemory(3), WebSocketMessageType.Binary, true, ct);
            var bytes = new ArraySegment<byte>(new byte[128]);
            var header = await peer.ReceiveAsync(bytes, ct);
            Assert.Equal(WebSocketMessageType.Binary, header.MessageType);
            Assert.True(header.EndOfMessage);
            Assert.Equal(sasl, bytes.AsSpan(0, header.Count).ToArray());
            await peer.ReceiveAsync(bytes, ct); // SASL mechanisms
            await peer.SendAsync("invalid"u8.ToArray(), WebSocketMessageType.Text, true, ct);
            var close = await peer.ReceiveAsync(bytes, ct);
            Assert.Equal(WebSocketCloseStatus.InvalidMessageType, close.CloseStatus);
            // A pending Close reply must not keep the handshake pool full.
            using var replacement = Upgrade();
            await replacement.ConnectAsync(endpoint, ct);
            await peer.CloseOutputAsync(WebSocketCloseStatus.InvalidMessageType, null, ct);

            var withoutSasl = sockets[1];
            await withoutSasl.SendAsync("AMQP\0\u0001\0\0"u8.ToArray(), WebSocketMessageType.Binary, true, ct);
            Assert.Equal(WebSocketCloseStatus.ProtocolError, (await withoutSasl.ReceiveAsync(bytes, ct)).CloseStatus);
            await sockets[2].CloseAsync(WebSocketCloseStatus.NormalClosure, null, ct);
            Assert.Equal(WebSocketCloseStatus.NormalClosure, sockets[2].CloseStatus);
        }
        finally
        {
            foreach (var socket in sockets)
                socket.Dispose();
        }
    }

    private static ServiceProvider WebSocketApplication(Uri endpoint, AmqpFactory? factory,
        string publisherKey, string workerKey) =>
        BuildApplication("AmqpWebSockets", endpoint, null, factory, publisherKey, workerKey, onlyTarget: Queue,
            configure: services => services.AddHttpClient(HttpResources.BrokerClient)
                .ConfigurePrimaryHttpMessageHandler(() => new SocketsHttpHandler
                {
                    SslOptions = { RemoteCertificateValidationCallback = factory?.SSL.RemoteCertificateValidationCallback }
                }));

    private static WebApplication CreateTlsServer(X509Certificate2 certificate)
    {
        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(server =>
            server.Listen(IPAddress.Loopback, 0, listen => listen.UseHttps(certificate)));
        builder.Services.AddSingleton(_ => new HttpClient(new SocketsHttpHandler
        {
            AllowAutoRedirect = false,
            UseCookies = false,
            UseProxy = false
        }));
        return builder.Build();
    }

    // One TLS origin for the HTTP control calls and the unmodified WebSocket byte stream.
    private static WebApplication CreateTlsProxy(BrokerProcess broker, X509Certificate2 certificate,
        Func<Stream, Stream, CancellationToken, Task>? firstConnection = null, Func<int?>? rejectUpgrade = null)
    {
        var proxy = CreateTlsServer(certificate);
        proxy.Run(async context =>
        {
            var ct = context.RequestAborted;
            if (context.Request.Path == "/amqp" && rejectUpgrade?.Invoke() is int status)
            {
                context.Response.StatusCode = status;
                return;
            }
            var target = new UriBuilder(broker.Address)
            {
                Path = context.Request.Path,
                Query = context.Request.QueryString.Value
            }.Uri;
            using var request = new HttpRequestMessage(new HttpMethod(context.Request.Method), target);
            if (context.Request.Method == "POST")
            {
                request.Content = new StreamContent(context.Request.Body);
                request.Content.Headers.TryAddWithoutValidation("Content-Type", context.Request.ContentType);
            }
            foreach (var header in new[] { "Authorization", "Spool-Amqp-Instance", "Connection", "Upgrade", "Origin",
                "Sec-WebSocket-Key", "Sec-WebSocket-Version", "Sec-WebSocket-Protocol" })
                if (context.Request.Headers.TryGetValue(header, out var value))
                    request.Headers.TryAddWithoutValidation(header, value.ToString());
            request.Headers.Add("X-Forwarded-Proto", context.Request.Scheme);
            var client = context.RequestServices.GetRequiredService<HttpClient>();
            using var response = await client.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, ct);
            context.Response.StatusCode = (int)response.StatusCode;
            if (response.StatusCode != HttpStatusCode.SwitchingProtocols)
            {
                context.Response.ContentType = response.Content.Headers.ContentType?.ToString();
                await response.Content.CopyToAsync(context.Response.Body, ct);
                return;
            }

            foreach (var header in new[] { "Upgrade", "Sec-WebSocket-Accept", "Sec-WebSocket-Protocol" })
                context.Response.Headers[header] = response.Headers.GetValues(header).Single();
            await using var downstream = await context.Features.Get<IHttpUpgradeFeature>()!.UpgradeAsync();
            await using var upstream = await response.Content.ReadAsStreamAsync(ct);
            using var stop = CancellationTokenSource.CreateLinkedTokenSource(ct);
            var forward = Interlocked.Exchange(ref firstConnection, null)
                ?? ((Stream source, Stream destination, CancellationToken token) => source.CopyToAsync(destination, token));
            var send = forward(downstream, upstream, stop.Token);
            var receive = forward(upstream, downstream, stop.Token);
            await Task.WhenAny(send, receive);
            await stop.CancelAsync();
            try { await Task.WhenAll(send, receive); }
            catch (Exception error) when (error is IOException or OperationCanceledException) { }
        });
        return proxy;
    }
}
