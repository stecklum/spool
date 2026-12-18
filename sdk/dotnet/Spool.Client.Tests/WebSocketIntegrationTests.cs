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
        await using var app = BuildApplication("AmqpWebSockets", address, null, factory, producer.Secret, worker.Secret);
        var error = await Assert.ThrowsAsync<SpoolProtocolException>(() => app.GetRequiredService<MessagePublisher>()
            .PublishJsonAsync(PublishTarget.Queue("jobs"), "job.disabled", new TestJob(80), cancellationToken: deadline.Token));
        Assert.Equal(SpoolFailureOutcome.NotSubmitted, error.Outcome);
        Assert.Contains("HTTP 404", error.Message);
        Assert.DoesNotContain(producer.Secret, error.Message);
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
        ServiceProvider Application(string publisherKey, bool trustProxy = true) =>
            BuildApplication("AmqpWebSockets", endpoint, null, trustProxy ? factory : null,
                publisherKey, worker.Secret, onlyTarget: Queue,
                configure: services => services.AddHttpClient(HttpResources.BrokerClient)
                    .ConfigurePrimaryHttpMessageHandler(() => new SocketsHttpHandler
                    {
                        SslOptions = { RemoteCertificateValidationCallback = factory.SSL.RemoteCertificateValidationCallback }
                    }));
        await using var untrusted = Application(producer.Secret, trustProxy: false);
        var tls = await Assert.ThrowsAsync<SpoolProtocolException>(() => untrusted.GetRequiredService<MessagePublisher>()
            .PublishJsonAsync(target, "job.tls", new TestJob(80), cancellationToken: ct));
        Assert.Equal(SpoolFailureOutcome.NotSubmitted, tls.Outcome);
        await using var denied = Application(ApiKey);
        var sasl = await Assert.ThrowsAsync<SpoolForbiddenException>(() => denied.GetRequiredService<MessagePublisher>()
            .PublishJsonAsync(target, "job.auth", new TestJob(80), cancellationToken: ct));
        Assert.Equal(SpoolFailureOutcome.NotSubmitted, sasl.Outcome);
        await using var app = Application(producer.Secret);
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
    public async Task WebSocket_upgrade_checks_the_binding_and_shares_handshake_slots_with_native_amqp()
    {
        await using var environment = await StartAmqpBrokerAsync(webSockets: true);
        var (broker, _, certificate, port, _, _) = environment;
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        var ct = deadline.Token;
        var endpoint = new UriBuilder(broker.Address) { Scheme = "ws", Path = "/amqp" }.Uri;

        // Simulate the trusted proxy on the isolated loopback hop. No credentials are sent.
        static ClientWebSocket Upgrade(string protocol = "amqp", bool https = true)
        {
            var socket = new ClientWebSocket();
            socket.Options.CollectHttpResponseDetails = true;
            socket.Options.AddSubProtocol(protocol);
            if (https)
                socket.Options.SetRequestHeader("X-Forwarded-Proto", "https");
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

        await ExpectFailure(Upgrade(https: false), HttpStatusCode.Forbidden);
        await ExpectFailure(Upgrade("AMQP"), HttpStatusCode.BadRequest);

        using var native = new TcpClient();
        await native.ConnectAsync(IPAddress.Loopback, port, ct);
        await using var tls = new SslStream(native.GetStream(), false, (_, peer, _, errors) =>
            peer?.GetCertHashString() == certificate.GetCertHashString()
            && (errors & SslPolicyErrors.RemoteCertificateNameMismatch) == 0);
        await tls.AuthenticateAsClientAsync(new SslClientAuthenticationOptions { TargetHost = "127.0.0.1" }, ct);
        var sockets = Enumerable.Range(0, 7).Select(_ => Upgrade()).ToArray();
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

            var withoutSasl = sockets[1];
            await withoutSasl.SendAsync("AMQP\0\u0001\0\0"u8.ToArray(), WebSocketMessageType.Binary, true, ct);
            Assert.Equal(WebSocketCloseStatus.ProtocolError, (await withoutSasl.ReceiveAsync(bytes, ct)).CloseStatus);
        }
        finally
        {
            foreach (var socket in sockets)
                socket.Dispose();
        }
    }

    // One TLS origin for the HTTP control calls and the unmodified WebSocket byte stream.
    private static WebApplication CreateTlsProxy(BrokerProcess broker, X509Certificate2 certificate)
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
        var proxy = builder.Build();
        proxy.Run(async context =>
        {
            var ct = context.RequestAborted;
            var target = new UriBuilder(broker.Address) { Path = context.Request.Path }.Uri;
            using var request = new HttpRequestMessage(new HttpMethod(context.Request.Method), target);
            if (context.Request.Method == "POST")
            {
                request.Content = new StreamContent(context.Request.Body);
                request.Content.Headers.TryAddWithoutValidation("Content-Type", context.Request.ContentType);
            }
            foreach (var header in new[] { "Authorization", "Spool-Amqp-Instance", "Connection", "Upgrade",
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
            var send = downstream.CopyToAsync(upstream, stop.Token);
            var receive = upstream.CopyToAsync(downstream, stop.Token);
            await Task.WhenAny(send, receive);
            await stop.CancelAsync();
            try { await Task.WhenAll(send, receive); }
            catch (Exception error) when (error is IOException or OperationCanceledException) { }
        });
        return proxy;
    }
}
