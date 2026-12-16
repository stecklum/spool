using System.Text.Json;

namespace Spool.Client;

public sealed class ConsumerOptions
{
    public int MaxConcurrency { get; set; } = 4;
    public TimeSpan LongPollWait { get; set; } = TimeSpan.FromSeconds(10);
    public TimeSpan LeaseRenewalInterval { get; set; } = TimeSpan.FromSeconds(10);
    public TimeSpan SettlementBuffer { get; set; } = TimeSpan.FromSeconds(1);
    public TimeSpan MaxProcessingDuration { get; set; } = TimeSpan.FromMinutes(2);
    public TimeSpan DrainTimeout { get; set; } = TimeSpan.FromSeconds(45);

    /// <summary>A named worker credential registered with SpoolBuilder. Omit to use the default credential.</summary>
    public string? CredentialName { get; set; }

    internal ConsumerOptions ValidatedCopy(bool renewal = true)
    {
        BrokerValue.Limit(MaxConcurrency, 16, nameof(MaxConcurrency));
        BrokerValue.Milliseconds(LongPollWait, 0, 30_000, nameof(LongPollWait));
        if ((renewal ? LeaseRenewalInterval < TimeSpan.FromSeconds(1) : LeaseRenewalInterval != TimeSpan.Zero)
            || SettlementBuffer <= TimeSpan.Zero || SettlementBuffer >= TimeSpan.FromSeconds(30)
            || MaxProcessingDuration <= SettlementBuffer || DrainTimeout <= TimeSpan.Zero
            || MaxProcessingDuration > MaxTimer || DrainTimeout > MaxTimer)
            throw new ArgumentOutOfRangeException(nameof(ConsumerOptions), "Consumer deadlines or renewal interval are invalid.");
        return (ConsumerOptions)MemberwiseClone();
    }

    private static readonly TimeSpan MaxTimer = TimeSpan.FromMilliseconds(uint.MaxValue - 1);
}

public interface IMessageHandler<T>
{
    Task HandleAsync(MessageContext<T> context, CancellationToken cancellationToken);
}

public sealed class MessageContext<T>
{
    private readonly TaskCompletionSource<DeadLetterRequest?> _decision;

    private MessageContext(LeasedMessage delivery, T payload, TaskCompletionSource<DeadLetterRequest?> decision)
    {
        _decision = decision;
        Namespace = delivery.Lease.Namespace;
        MessageId = delivery.Message.MessageId;
        DeliveryId = delivery.DeliveryId;
        Target = delivery.Target;
        Subject = delivery.Message.Subject;
        AttemptCount = delivery.AttemptCount;
        Payload = payload;
        ContentType = delivery.Message.ContentType;
        Headers = delivery.Message.Headers;
        CorrelationId = delivery.Message.CorrelationId;
        OrderingKey = delivery.Message.OrderingKey;
        DeduplicationKey = delivery.Message.DeduplicationKey;
        TimeToLive = delivery.Message.TimeToLive;
        AcceptedAt = delivery.Message.AcceptedAt;
    }

    internal static MessageContext<T> Decode(LeasedMessage delivery, TaskCompletionSource<DeadLetterRequest?> decision)
    {
        var payload = typeof(T) == typeof(ReadOnlyMemory<byte>)
            ? (T)(object)delivery.Message.Payload
            : JsonSerializer.Deserialize<T>(delivery.Message.Payload.Span, MessageJson.Options) ?? throw new JsonException();
        return new(delivery, payload, decision);
    }

    /// <summary>Ends this delivery without further retries and waits for broker confirmation.</summary>
    /// <remarks>Return from the handler after awaiting this call. The first call owns cancellation.
    /// Repeated calls share its outcome. An unconfirmed request is left to broker recovery.</remarks>
    public async Task DeadLetterAsync(CancellationToken cancellationToken = default)
    {
        _decision.TrySetResult(new DeadLetterRequest(cancellationToken));
        var request = await _decision.Task.ConfigureAwait(false)
            ?? throw new InvalidOperationException("The handler has already finished processing this delivery.");
        await request.Confirmation.Task.ConfigureAwait(false);
    }

    public string Namespace { get; }
    public string MessageId { get; }
    public string DeliveryId { get; }
    public DeliveryTarget Target { get; }
    public string Subject { get; }
    public ulong AttemptCount { get; }
    public T Payload { get; }
    public string ContentType { get; }
    public IReadOnlyList<MessageHeader> Headers { get; }
    public string? CorrelationId { get; }
    public string? DeduplicationKey { get; }
    public string? OrderingKey { get; }
    public TimeSpan? TimeToLive { get; }
    public DateTimeOffset AcceptedAt { get; }
}
