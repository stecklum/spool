using System.Net;
using System.Text.Json;

namespace Spool.Client.Protocol;

internal sealed record TargetDto(string Kind, string? Name = null, string? Topic = null, string? Subscription = null)
{
    internal static TargetDto From(PublishTarget target) =>
        new(target.Kind == PublishTargetKind.Queue ? "queue" : "topic", target.Name);

    internal static TargetDto From(DeliveryTarget target) =>
        target.Kind == DeliveryTargetKind.Queue
            ? new("queue", target.Name)
            : new("subscription", Topic: target.Topic, Subscription: target.Name);

    internal PublishTarget ToPublishTarget() => (Kind, Name, Topic, Subscription) switch
    {
        ("queue", not null, null, null) => PublishTarget.Queue(Name),
        ("topic", not null, null, null) => PublishTarget.Topic(Name),
        _ => throw new JsonException()
    };
}

internal sealed record PublishDto(TargetDto Target, string Subject, string ContentType,
    ReadOnlyMemory<byte> PayloadBase64, string[][] Headers, string? CorrelationId, string? DeduplicationKey, long? TtlMs,
    long? ScheduledAtUnixMs,
    [property: System.Text.Json.Serialization.JsonIgnore(Condition = System.Text.Json.Serialization.JsonIgnoreCondition.WhenWritingNull)]
    string? OrderingKey);

internal sealed record ReceiveDto(TargetDto Target, int Limit, long WaitMs);
internal sealed record SettlementDto(string LeaseToken);
internal sealed record BatchSettlementDto(string DeliveryId, string LeaseToken);
internal sealed record CompleteBatchDto(BatchSettlementDto[] Settlements);
internal sealed record CompleteBatchResponseDto(CompleteResultDto[] Results);
internal sealed record CompleteResultDto(string DeliveryId, string Status);
internal sealed record DeadLetterQueryDto(TargetDto Target, int Limit);
internal sealed record CreateApiKeyDto(string Application);

internal sealed record AmqpCapabilitiesDto(int Version, string Instance, string Namespace, string Application);

internal sealed class ReceiptDto
{
    public required string Outcome { get; init; }
    public required string MessageId { get; init; }
    public required long AcceptedAtUnixMs { get; init; }
    public required int DeliveryCount { get; init; }

    internal PublishReceipt ToModel(HttpStatusCode status)
    {
        var outcome = (Outcome, status) switch
        {
            ("created", HttpStatusCode.Created) => PublishOutcome.Created,
            ("existing", HttpStatusCode.OK) => PublishOutcome.Existing,
            _ => throw new JsonException()
        };
        if (DeliveryCount < 1)
            throw new JsonException();
        return new(outcome, WireValue.Id(MessageId), WireValue.Time(AcceptedAtUnixMs), DeliveryCount);
    }
}

internal sealed class MessageDto
{
    public required string MessageId { get; init; }
    public required TargetDto Target { get; init; }
    public required string Subject { get; init; }
    public required string ContentType { get; init; }
    public required byte[] PayloadBase64 { get; init; }
    public required string[][] Headers { get; init; }
    public string? CorrelationId { get; init; }
    public string? DeduplicationKey { get; init; }
    public string? OrderingKey { get; init; }
    public long? TtlMs { get; init; }
    public required long AcceptedAtUnixMs { get; init; }

    internal BrokerMessage ToModel() => new(
        WireValue.Id(MessageId), Target.ToPublishTarget(), WireValue.NonEmpty(Subject), WireValue.NonEmpty(ContentType),
        PayloadBase64.Length <= 256 * 1024 ? PayloadBase64 : throw new JsonException(),
        Array.AsReadOnly(Headers.Select(header => header is [not null, not null]
            ? new MessageHeader(header[0], header[1]) : throw new JsonException()).ToArray()),
        CorrelationId, DeduplicationKey,
        TtlMs is { } ttl ? WireValue.Ttl(ttl) : null, WireValue.Time(AcceptedAtUnixMs)) { OrderingKey = OrderingKey };
}

internal sealed class LeaseDto
{
    public required string Token { get; init; }
    public required long ExpiresAtUnixMs { get; init; }

    internal LeaseHandle ToModel(Uri broker, string @namespace, string id, TimeProvider time)
    {
        if (Token.Length != 36 || Token[14] != '4' || !"89ab".Contains(Token[19])
            || !Guid.TryParseExact(Token, "D", out var guid) || guid.ToString("D") != Token)
            throw new JsonException();
        return new(broker, @namespace, WireValue.Id(id), Token, WireValue.Time(ExpiresAtUnixMs), time);
    }
}

internal sealed class DeliveryDto
{
    public required string DeliveryId { get; init; }
    public required ulong AttemptCount { get; init; }
    public required LeaseDto Lease { get; init; }
    public required MessageDto Message { get; init; }

    internal LeasedMessage ToModel(Uri broker, string @namespace, DeliveryTarget target, TimeProvider time)
    {
        var message = Message.ToModel();
        WireValue.CheckTarget(target, message.Target);
        return new(target, Lease.ToModel(broker, @namespace, DeliveryId, time), WireValue.Attempts(AttemptCount), message);
    }
}

internal sealed class DeadLetterDto
{
    public required string DeliveryId { get; init; }
    public required ulong AttemptCount { get; init; }
    public required string Reason { get; init; }
    public required long DeadLetteredAtUnixMs { get; init; }
    public required MessageDto Message { get; init; }

    internal DeadLetter ToModel(DeliveryTarget target)
    {
        var message = Message.ToModel();
        WireValue.CheckTarget(target, message.Target);
        return new(WireValue.Id(DeliveryId), AttemptCount, WireValue.NonEmpty(Reason),
            WireValue.Time(DeadLetteredAtUnixMs), message);
    }
}

internal sealed class ReceiveResponseDto { public required DeliveryDto[] Deliveries { get; init; } }
internal sealed class DeadLetterResponseDto { public required DeadLetterDto[] DeadLetters { get; init; } }
internal sealed class SubscriptionsDto { public required SubscriptionDto[] Subscriptions { get; init; } }

internal sealed class NameDto
{
    public required string Name { get; init; }
    internal NamedResource ToModel() => new(BrokerValue.EntityName(Name, nameof(Name)));
}

internal sealed class SubscriptionDto
{
    public required string Name { get; init; }
    public required string[] Filters { get; init; }
    internal Subscription ToModel() => new(BrokerValue.EntityName(Name, nameof(Name)), WireValue.Map(Filters, WireValue.NonEmpty));
}

internal sealed class PageDto<T> where T : class
{
    public required T[] Items { get; init; }
    public string? NextAfter { get; init; }

    internal Page<TModel> ToModel<TModel>(int limit, Func<T, TModel> map, Func<string, bool> validateCursor)
    {
        if (Items.Length > limit || (NextAfter is { } cursor && !validateCursor(cursor)))
            throw new JsonException();
        return new(WireValue.Map(Items, map), NextAfter);
    }
}

internal class ApiKeyInfoDto
{
    public required string KeyId { get; init; }
    public required string Namespace { get; init; }
    public required string Application { get; init; }
    public required long CreatedAtUnixMs { get; init; }
    public long? RevokedAtUnixMs { get; init; }
    public long? ExpiresAtUnixMs { get; init; }

    internal ApiKeyInfo ToModel(string expectedNamespace)
    {
        if (!BrokerValue.IsApiKeyId(KeyId) || Namespace != expectedNamespace || RevokedAtUnixMs < CreatedAtUnixMs
            || ExpiresAtUnixMs <= CreatedAtUnixMs)
            throw new JsonException();
        return new(KeyId, Namespace, BrokerValue.EntityName(Application, nameof(Application)),
            WireValue.Time(CreatedAtUnixMs), RevokedAtUnixMs is { } revoked ? WireValue.Time(revoked) : null)
        {
            ExpiresAt = ExpiresAtUnixMs is { } expires ? WireValue.Time(expires) : null
        };
    }
}

internal sealed class IssuedApiKeyDto : ApiKeyInfoDto
{
    public required string ApiKey { get; init; }

    internal IssuedApiKey ToIssuedModel(string @namespace, string application)
    {
        var info = ToModel(@namespace);
        if (info.Application != application || info.RevokedAt is not null || !BrokerValue.IsApiKey(ApiKey)
            || !ApiKey.AsSpan(9, 22).SequenceEqual(KeyId))
            throw new JsonException();
        return new(info, ApiKey);
    }
}

internal static class WireValue
{
    internal static DateTimeOffset Time(long value) =>
        value >= 0 ? DateTimeOffset.FromUnixTimeMilliseconds(value) : throw new JsonException();

    internal static TimeSpan Ttl(long value) =>
        value is >= 1_000 and <= 604_800_000 ? TimeSpan.FromMilliseconds(value) : throw new JsonException();

    internal static string Id(string value) =>
        value.Length is >= 1 and <= 19 && value[0] != '0' && value.All(char.IsAsciiDigit)
            && (value.Length < 19 || string.CompareOrdinal(value, "9223372036854775807") <= 0)
            ? value : throw new JsonException();

    internal static ulong Attempts(ulong value) => value != 0 ? value : throw new JsonException();

    internal static string NonEmpty(string value) => value.Length != 0 ? value : throw new JsonException();

    internal static IReadOnlyList<TResult> Map<T, TResult>(T[] values, Func<T, TResult> map) where T : class =>
        Array.AsReadOnly(values.Select(value => value is null ? throw new JsonException() : map(value)).ToArray());

    internal static void CheckTarget(DeliveryTarget delivery, PublishTarget publish)
    {
        bool matches = delivery.Kind == DeliveryTargetKind.Queue
            ? publish.Kind == PublishTargetKind.Queue && publish.Name == delivery.Name
            : publish.Kind == PublishTargetKind.Topic && publish.Name == delivery.Topic;
        if (!matches)
            throw new JsonException();
    }
}

internal static class Expect
{
    internal static T Json<T>(HttpStatusCode status, HttpStatusCode expected, ReadOnlyMemory<byte> body) where T : class =>
        status == expected ? HttpJson.Decode<T>(body) : throw new JsonException();

    internal static bool NoContent(HttpStatusCode status, ReadOnlyMemory<byte> body) =>
        status == HttpStatusCode.NoContent && body.IsEmpty ? true : throw new JsonException();
}
