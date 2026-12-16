using System.Diagnostics;
using System.Text.Json.Serialization;

namespace Spool.Client;

public sealed record MessageHeader(string Name, string Value);

internal sealed class PublishMessage
{
    public required PublishTarget Target { get; init; }
    public required string Subject { get; init; }
    public required string ContentType { get; init; }
    public required ReadOnlyMemory<byte> Payload { get; init; }
    public IReadOnlyList<MessageHeader> Headers { get; init; } = [];
    public string? CorrelationId { get; init; }
    public string? DeduplicationKey { get; init; }
    public string? OrderingKey { get; init; }
    public TimeSpan? TimeToLive { get; init; }
    public DateTimeOffset? ScheduledAt { get; init; }
}

public enum PublishOutcome
{
    Created,
    Existing
}

public sealed record PublishReceipt(
    PublishOutcome Outcome,
    string MessageId,
    DateTimeOffset AcceptedAt,
    int DeliveryCount);

internal sealed class ReceiveOptions
{
    public int Limit { get; init; } = 1;
    public TimeSpan Wait { get; init; }
}

public sealed record BrokerMessage(
    string MessageId,
    PublishTarget Target,
    string Subject,
    string ContentType,
    ReadOnlyMemory<byte> Payload,
    IReadOnlyList<MessageHeader> Headers,
    string? CorrelationId,
    string? DeduplicationKey,
    TimeSpan? TimeToLive,
    DateTimeOffset AcceptedAt)
{
    public string? OrderingKey { get; init; }
}

[DebuggerDisplay("Lease {DeliveryId} (token redacted)")]
internal sealed class LeaseHandle
{
    private static readonly TimeSpan MaxLifetime = TimeSpan.FromSeconds(30);

    private readonly TimeProvider _time;
    private readonly long _confirmedAtTimestamp;
    private readonly TimeSpan _confirmedLifetime;

    internal LeaseHandle(Uri broker, string @namespace, string deliveryId, string token,
        DateTimeOffset expiresAt, TimeProvider time)
        : this(broker, @namespace, deliveryId, token, expiresAt, time, time.GetTimestamp(),
            Min(MaxLifetime, expiresAt - time.GetUtcNow()))
    { }

    private LeaseHandle(Uri broker, string @namespace, string deliveryId, string token,
        DateTimeOffset expiresAt, TimeProvider time, long confirmedAtTimestamp, TimeSpan confirmedLifetime)
    {
        Broker = broker;
        Namespace = @namespace;
        DeliveryId = deliveryId;
        Token = token;
        ExpiresAt = expiresAt;
        _time = time;
        _confirmedAtTimestamp = confirmedAtTimestamp;
        _confirmedLifetime = confirmedLifetime;
    }

    public string DeliveryId { get; }
    public DateTimeOffset ExpiresAt { get; }

    internal Uri Broker { get; }
    internal string Namespace { get; }

    [JsonIgnore, DebuggerBrowsable(DebuggerBrowsableState.Never)]
    internal string Token { get; }

    internal TimeSpan Remaining
    {
        get
        {
            var monotonic = _confirmedLifetime - _time.GetElapsedTime(_confirmedAtTimestamp);
            return Min(monotonic, ExpiresAt - _time.GetUtcNow());
        }
    }

    internal LeaseHandle WithConfirmedExpiry(DateTimeOffset expiresAt)
    {
        var expiryChange = expiresAt - ExpiresAt;
        if (expiryChange <= TimeSpan.Zero)
            return new(Broker, Namespace, DeliveryId, Token, expiresAt, _time,
                _confirmedAtTimestamp, _confirmedLifetime + expiryChange);

        // A clock rollback must not turn a small broker extension into a fresh 30-second window.
        var confirmedAt = _time.GetTimestamp();
        var extendedRemaining = _confirmedLifetime - _time.GetElapsedTime(_confirmedAtTimestamp, confirmedAt) + expiryChange;
        var confirmedRemaining = Min(Min(MaxLifetime, expiresAt - _time.GetUtcNow()), extendedRemaining);
        return new(Broker, Namespace, DeliveryId, Token, expiresAt, _time, confirmedAt, confirmedRemaining);
    }

    private static TimeSpan Min(TimeSpan left, TimeSpan right) => left < right ? left : right;

    public override string ToString() => $"Lease {DeliveryId} (token redacted)";
}

internal enum CompleteStatus
{
    Completed,
    LeaseLost
}

internal sealed record CompleteResult(string DeliveryId, CompleteStatus Status);

internal sealed record LeasedMessage(
    DeliveryTarget Target,
    LeaseHandle Lease,
    ulong AttemptCount,
    BrokerMessage Message)
{
    public string DeliveryId => Lease.DeliveryId;
}

public sealed record DeadLetter(
    string DeliveryId,
    ulong AttemptCount,
    string Reason,
    DateTimeOffset DeadLetteredAt,
    BrokerMessage Message);
