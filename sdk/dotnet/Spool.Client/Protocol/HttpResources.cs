using System.Buffers;
using System.Diagnostics;
using System.Text.Json;
using System.Text.Json.Serialization;
using Microsoft.Extensions.DependencyInjection;

namespace Spool.Client.Protocol;

internal static class HttpResources
{
    internal const string BrokerClient = "Spool.Broker";
    internal const string PollClient = "Spool.ReceivePoll";
    internal const string TokenClient = "Spool.OAuth2";

    private static readonly Lazy<IHttpClientFactory> Shared = new(() =>
    {
        var services = new ServiceCollection();
        AddClients(services);
        return services.BuildServiceProvider().GetRequiredService<IHttpClientFactory>();
    });

    internal static IHttpClientFactory DefaultFactory => Shared.Value;

    internal static void AddClients(IServiceCollection services)
    {
        AddClient(services, BrokerClient);
        AddClient(services, PollClient, traceHttp: false);
        AddClient(services, TokenClient);
    }

    private static void AddClient(IServiceCollection services, string name, bool traceHttp = true) =>
        services.AddHttpClient(name, client => client.Timeout = Timeout.InfiniteTimeSpan)
            .ConfigurePrimaryHttpMessageHandler(() => new SocketsHttpHandler
            {
                AllowAutoRedirect = false,
                UseCookies = false,
                UseProxy = false,
                MaxConnectionsPerServer = 32,
                ActivityHeadersPropagator = traceHttp ? DistributedContextPropagator.Current : null
            })
            .RemoveAllLoggers();
}

internal static class HttpJson
{
    internal const int MaxRequestBytes = 512 * 1024;
    internal const int MaxSuccessBytes = 8 * 1024 * 1024;
    internal const int MaxErrorBytes = 16 * 1024;
    internal const int MaxTokenBytes = 64 * 1024;

    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
        RespectNullableAnnotations = true
    };

    internal static byte[] Snapshot<T>(T value)
    {
        using var stream = new RequestBuffer();
        JsonSerializer.Serialize(stream, value, JsonOptions);
        return stream.ToArray();
    }

    internal static bool IsJson(HttpContent content)
    {
        var mediaType = content.Headers.ContentType?.MediaType;
        return mediaType is not null && mediaType.Equals("application/json", StringComparison.OrdinalIgnoreCase);
    }

    internal static T Decode<T>(ReadOnlyMemory<byte> body) where T : class =>
        JsonSerializer.Deserialize<T>(body.Span, JsonOptions) ?? throw new JsonException();

    internal static async Task<ReadOnlyMemory<byte>> ReadAsync(HttpContent content, int limit, CancellationToken cancellationToken)
    {
        if (content.Headers.ContentLength > limit)
            throw new BodyTooLargeException();

        using var stream = await content.ReadAsStreamAsync(cancellationToken).ConfigureAwait(false);
        using var body = new MemoryStream();
        var buffer = ArrayPool<byte>.Shared.Rent(16 * 1024);
        try
        {
            int read;
            while ((read = await stream.ReadAsync(buffer.AsMemory(0, 16 * 1024), cancellationToken).ConfigureAwait(false)) != 0)
            {
                if (read > limit - body.Length)
                    throw new BodyTooLargeException();
                body.Write(buffer, 0, read);
            }
            return body.GetBuffer().AsMemory(0, (int)body.Length);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer, clearArray: true);
        }
    }

    private sealed class RequestBuffer : MemoryStream
    {
        public override void Write(byte[] buffer, int offset, int count)
        {
            CheckSize(count);
            base.Write(buffer, offset, count);
        }

        public override void Write(ReadOnlySpan<byte> buffer)
        {
            CheckSize(buffer.Length);
            base.Write(buffer);
        }

        private void CheckSize(int count)
        {
            if (count > MaxRequestBytes - Position)
                throw new SpoolProtocolException("The broker request exceeds 512 KiB.", SpoolFailureOutcome.NotSubmitted);
        }
    }
}

internal sealed class BodyTooLargeException : Exception;
