using System.Text.Json;

namespace Spool.Client;

public sealed class PublishOptions
{
    public IReadOnlyList<MessageHeader> Headers { get; init; } = [];
    public string? CorrelationId { get; init; }
    public string? DeduplicationKey { get; init; }
    public string? OrderingKey { get; init; }
    public TimeSpan? TimeToLive { get; init; }
    /// <summary>The earliest time the broker may deliver the message. TimeToLive starts at this time.</summary>
    public DateTimeOffset? ScheduledAt { get; init; }
}

public sealed class MessagePublisher
{
    internal const string DeduplicationProperty = "spool-deduplication-key";

    private readonly Func<PublishMessage, CancellationToken, Task<PublishReceipt>> _publish;
    private readonly Func<Guid, CancellationToken, Task<PublishReceipt>>? _recoverReceipt;

    internal MessagePublisher(ISpoolClient client)
    {
        ArgumentNullException.ThrowIfNull(client);
        _publish = client.PublishAsync;
    }

    internal MessagePublisher(Func<PublishMessage, CancellationToken, Task<PublishReceipt>> publish,
        Func<Guid, CancellationToken, Task<PublishReceipt>> recoverReceipt) =>
        (_publish, _recoverReceipt) = (publish, recoverReceipt);

    /// <summary>Reads an accepted AMQP publish's stored receipt using the configured publisher credential.</summary>
    public Task<PublishReceipt> RecoverPublishReceiptAsync(Guid receiptId, CancellationToken cancellationToken = default)
    {
        if (receiptId == Guid.Empty)
            throw new ArgumentException("Supply a broker publish receipt ID.", nameof(receiptId));
        if (_recoverReceipt is null)
            throw new NotSupportedException("Publish receipt recovery requires the AMQP transport.");
        return _recoverReceipt(receiptId, cancellationToken);
    }

    public Task<PublishReceipt> PublishAsync(PublishTarget target, string subject, string contentType, ReadOnlyMemory<byte> payload,
        PublishOptions? options = null, CancellationToken cancellationToken = default)
    {
        options ??= new();
        ArgumentNullException.ThrowIfNull(options.Headers);
        if (options.Headers.Any(header => string.Equals(header?.Name, DeduplicationProperty, StringComparison.OrdinalIgnoreCase)))
            throw new ArgumentException($"The {DeduplicationProperty} header is reserved. Use PublishOptions.DeduplicationKey.", nameof(options));
        return _publish(new PublishMessage
        {
            Target = target,
            Subject = subject,
            ContentType = contentType,
            Payload = payload,
            Headers = options.Headers,
            CorrelationId = options.CorrelationId,
            OrderingKey = options.OrderingKey,
            DeduplicationKey = options.DeduplicationKey,
            TimeToLive = options.TimeToLive,
            ScheduledAt = options.ScheduledAt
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
