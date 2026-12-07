using System.Text.Json;

namespace Spool.Client;

public sealed class PublishOptions
{
    public IReadOnlyList<MessageHeader> Headers { get; init; } = [];
    public string? CorrelationId { get; init; }
    public string? DeduplicationKey { get; init; }
    public TimeSpan? TimeToLive { get; init; }
}

public sealed class MessagePublisher
{
    private readonly Func<PublishMessage, CancellationToken, Task<PublishReceipt>> _publish;

    internal MessagePublisher(ISpoolClient client)
    {
        ArgumentNullException.ThrowIfNull(client);
        _publish = client.PublishAsync;
    }

    internal MessagePublisher(Func<PublishMessage, CancellationToken, Task<PublishReceipt>> publish) =>
        _publish = publish;

    public Task<PublishReceipt> PublishAsync(PublishTarget target, string subject, string contentType, ReadOnlyMemory<byte> payload,
        PublishOptions? options = null, CancellationToken cancellationToken = default)
    {
        options ??= new();
        return _publish(new PublishMessage
        {
            Target = target,
            Subject = subject,
            ContentType = contentType,
            Payload = payload,
            Headers = options.Headers,
            CorrelationId = options.CorrelationId,
            DeduplicationKey = options.DeduplicationKey,
            TimeToLive = options.TimeToLive
        }, cancellationToken);
    }

    public Task<PublishReceipt> PublishJsonAsync<T>(PublishTarget target, string subject, T payload,
        PublishOptions? options = null, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return PublishAsync(target, subject, "application/json", JsonSerializer.SerializeToUtf8Bytes(payload, MessageJson.Options),
            options, cancellationToken);
    }
}

internal static class MessageJson
{
    internal static readonly JsonSerializerOptions Options = new(JsonSerializerDefaults.Web);
}
