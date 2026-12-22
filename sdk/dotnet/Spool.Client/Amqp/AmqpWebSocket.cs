using System.Net;
using System.Net.Security;
using System.Net.WebSockets;
using System.Security.Authentication;
using global::Amqp;
using global::Amqp.Handler;

namespace Spool.Client.Amqp;

// AMQPNetLite.Core supplies the AMQP state machine and SASL. Its custom transport
// hook lets us keep credentials out of the HTTP upgrade and require the amqp binding.
internal sealed class AmqpWebSocket(ClientWebSocket socket, HttpMessageInvoker http) : IAsyncTransport
{
    private const int MaxMessageBytes = (272 + 64) * 1024;
    private const string Subprotocol = "amqp";
    private int _received;
    private int _closed;

    internal static async Task<Connection> ConnectAsync(Uri endpoint, Address address, IHandler? observer,
        RemoteCertificateValidationCallback? validate, CancellationToken token)
    {
        var client = new ClientWebSocket();
        client.Options.AddSubProtocol(Subprotocol);
        client.Options.CollectHttpResponseDetails = true;
        var invoker = new HttpMessageInvoker(new SocketsHttpHandler
        {
            AllowAutoRedirect = false,
            UseCookies = false,
            UseProxy = false,
            SslOptions = { RemoteCertificateValidationCallback = validate }
        });
        var transport = new AmqpWebSocket(client, invoker);
        try
        {
            await client.ConnectAsync(endpoint, invoker, token).ConfigureAwait(false);
            // ClientWebSocket.SubProtocol returns our requested spelling even
            // when the response differs in case. Validate the wire value before SASL.
            if (client.HttpStatusCode != HttpStatusCode.SwitchingProtocols
                || client.HttpResponseHeaders is not { } headers
                || !headers.TryGetValue("Sec-WebSocket-Protocol", out var selected)
                || !selected.SequenceEqual([Subprotocol], StringComparer.Ordinal))
                throw new AmqpWebSocketUpgradeException(client.HttpStatusCode);

            // The library's SASL exchange precedes its cancellation registration.
            using var cancel = token.Register(client.Abort);
            using var provider = new Provider(transport);
            var factory = new ConnectionFactory([provider]);
            factory.AMQP.MaxFrameSize = 64 * 1024;
            // Negotiate AMQP heartbeats end to end. A proxy can keep the
            // WebSocket open even after it stops forwarding broker traffic.
            factory.AMQP.IdleTimeout = 30_000;
            return await factory.CreateAsync(address, token, observer).ConfigureAwait(false);
        }
        catch (Exception error)
        {
            var status = client.HttpStatusCode;
            await transport.CloseAsync().ConfigureAwait(false);
            token.ThrowIfCancellationRequested();
            if (error is WebSocketException or HttpRequestException)
            {
                if (error.GetBaseException() is AuthenticationException
                    || error.InnerException is HttpRequestException { HttpRequestError: HttpRequestError.SecureConnectionError })
                    throw new AuthenticationException("The WebSocket TLS handshake failed.");
                throw new AmqpWebSocketUpgradeException(status);
            }
            throw;
        }
    }

    private sealed class Provider : TransportProvider
    {
        private readonly AmqpWebSocket _transport;

        internal Provider(AmqpWebSocket transport)
        {
            AddressSchemes = ["wss"];
            _transport = transport;
        }

        public override Task<IAsyncTransport> CreateAsync(Address address) =>
            Task.FromResult<IAsyncTransport>(_transport);
    }

    public void SetConnection(Connection connection) { }

    public void Send(ByteBuffer buffer) => SendAsync(buffer).GetAwaiter().GetResult();

    public async Task SendAsync(IList<ByteBuffer> bufferList, int listSize)
    {
        // Preserve the standalone eight-byte protocol headers even when
        // AMQPNetLite batches them with the next frame.
        foreach (var buffer in bufferList)
            await SendAsync(buffer).ConfigureAwait(false);
    }

    private async Task SendAsync(ByteBuffer buffer)
    {
        try
        {
            await socket.SendAsync(buffer.Buffer.AsMemory(buffer.Offset, buffer.Length),
                WebSocketMessageType.Binary, true, CancellationToken.None).ConfigureAwait(false);
        }
        catch (WebSocketException)
        {
            throw new IOException("The AMQP WebSocket send failed.");
        }
    }

    public int Receive(byte[] buffer, int offset, int count) =>
        ReceiveAsync(buffer, offset, count).GetAwaiter().GetResult();

    public async Task<int> ReceiveAsync(byte[] buffer, int offset, int count)
    {
        try
        {
            while (count > 0)
            {
                var chunk = await socket.ReceiveAsync(buffer.AsMemory(offset, count), CancellationToken.None)
                    .ConfigureAwait(false);
                if (chunk.MessageType == WebSocketMessageType.Close)
                {
                    await CloseAsync().ConfigureAwait(false);
                    return 0;
                }
                if (chunk.MessageType != WebSocketMessageType.Binary || chunk.Count > MaxMessageBytes - _received)
                    throw new IOException("Invalid AMQP WebSocket message.");
                _received = chunk.EndOfMessage ? 0 : _received + chunk.Count;
                if (chunk.Count > 0)
                    return chunk.Count;
            }
            return 0;
        }
        catch (WebSocketException)
        {
            throw new IOException("The AMQP WebSocket receive failed.");
        }
    }

    // AMQPNetLite calls this synchronous hook after the AMQP close exchange.
    public void Close() => CloseAsync().GetAwaiter().GetResult();

    private async Task CloseAsync()
    {
        if (Interlocked.Exchange(ref _closed, 1) != 0)
            return;
        try
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromMilliseconds(500));
            if (socket.State == WebSocketState.CloseReceived)
                await socket.CloseOutputAsync(socket.CloseStatus ?? WebSocketCloseStatus.NormalClosure,
                    null, timeout.Token).ConfigureAwait(false);
            else if (socket.State == WebSocketState.Open)
                await socket.CloseAsync(WebSocketCloseStatus.NormalClosure, null, timeout.Token).ConfigureAwait(false);
        }
        catch (Exception error) when (error is WebSocketException or OperationCanceledException
            or IOException or ObjectDisposedException)
        {
            // A lost peer must not delay reconnect or mask the original failure.
        }
        finally
        {
            socket.Dispose();
            http.Dispose();
        }
    }
}

internal sealed class AmqpWebSocketUpgradeException(HttpStatusCode status) : Exception(status switch
{
    0 => "The AMQP WebSocket upgrade failed.",
    HttpStatusCode.SwitchingProtocols => "The WebSocket endpoint did not negotiate the amqp protocol (HTTP 101).",
    _ => $"The AMQP WebSocket upgrade failed with HTTP {(int)status}."
})
{
    internal HttpStatusCode? StatusCode { get; } = status == 0 ? null : status;
    internal bool IsTransient { get; } = (int)status is 0 or 408 or 429 or >= 500 and <= 599;
}
