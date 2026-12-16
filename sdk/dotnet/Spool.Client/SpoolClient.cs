using System.Net;
using System.Text.Json;
using Spool.Client.Protocol;

namespace Spool.Client;

internal interface ISpoolClient : ILeaseSettlement
{
    Task<PublishReceipt> PublishAsync(PublishMessage message, CancellationToken cancellationToken = default);
    Task<IReadOnlyList<LeasedMessage>> ReceiveAsync(DeliveryTarget target, ReceiveOptions options,
        CancellationToken cancellationToken = default);
    Task<IReadOnlyList<CompleteResult>> CompleteBatchAsync(IReadOnlyList<LeaseHandle> leases,
        CancellationToken cancellationToken = default);
}

internal sealed class SpoolClient : ISpoolClient, IAmqpControl, IAmqpInstanceControl
{
    private static readonly TimeSpan SettlementBudget = TimeSpan.FromSeconds(5);
    private static readonly SettlementOperation<bool> CompleteSettlement = new("complete", ReadNoContent);
    private static readonly SettlementOperation<bool> AbandonSettlement = new("abandon", ReadNoContent);
    private static readonly SettlementOperation<bool> DeadLetterSettlement = new("dead-letter", ReadNoContent);
    private static readonly SettlementOperation<LeaseHandle> RenewSettlement = new("renew", ReadRenewedLease);

    private readonly Uri _address;
    private readonly TimeProvider _time;
    private readonly SpoolHttpTransport _transport;
    private readonly string _scope;

    public SpoolClient(Uri address, string @namespace, ICredentialProvider credentials, TimeProvider? timeProvider = null)
        : this(address, @namespace, credentials, HttpResources.DefaultFactory, timeProvider ?? TimeProvider.System) { }

    internal SpoolClient(Uri address, string @namespace, ICredentialProvider credentials, IHttpClientFactory clients, TimeProvider time)
    {
        ArgumentNullException.ThrowIfNull(credentials);
        _address = BrokerValue.Address(address);
        Namespace = BrokerValue.EntityName(@namespace, nameof(@namespace));
        _scope = $"v1/namespaces/{Namespace}";
        _time = time;
        _transport = new(_address, clients, credentials, time);
    }

    private SpoolClient(SpoolClient client, Guid instance)
    {
        (_address, Namespace, _time, _scope) = (client._address, client.Namespace, client._time, client._scope);
        _transport = client._transport.ForAmqpInstance(instance);
    }

    public IAmqpInstanceControl ForAmqpInstance(Guid instance) => new SpoolClient(this, instance);

    public string Namespace { get; }

    public Task<PublishReceipt> PublishAsync(PublishMessage message, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(message.Target);
        ArgumentException.ThrowIfNullOrEmpty(message.Subject);
        ArgumentException.ThrowIfNullOrEmpty(message.ContentType);
        ArgumentNullException.ThrowIfNull(message.Headers);
        if (message.Headers.Count > 32)
            throw new ArgumentException("The message has more than 32 headers.", nameof(message));
        if (message.Payload.Length > 256 * 1024)
            throw new ArgumentException("The message payload exceeds 256 KiB.", nameof(message));

        long? ttl = message.TimeToLive is { } value
            ? BrokerValue.Milliseconds(value, 1_000, 604_800_000, nameof(message.TimeToLive))
            : null;
        var headers = message.Headers.Select(header => header is { Name: not null, Value: not null }
            ? new[] { header.Name, header.Value }
            : throw new ArgumentException("Headers must contain a name and value.", nameof(message))).ToArray();
        var snapshot = HttpJson.Snapshot(new PublishDto(TargetDto.From(message.Target), message.Subject,
            message.ContentType, message.Payload, headers, message.CorrelationId, message.DeduplicationKey, ttl,
            message.ScheduledAt?.ToUnixTimeMilliseconds(), message.OrderingKey));
        return _transport.ExecuteAsync(HttpMethod.Post, $"{_scope}/publish", snapshot,
            message.DeduplicationKey is not null ? BrokerOperation.DeduplicatedPublish : BrokerOperation.Mutation,
            SpoolHttpTransport.StandardBudget, (status, body) => HttpJson.Decode<ReceiptDto>(body).ToModel(status), cancellationToken);
    }

    public Task<AmqpCapabilitiesDto> GetAmqpCapabilitiesAsync(CancellationToken cancellationToken) =>
        _transport.ExecuteAsync(HttpMethod.Get, $"{_scope}/amqp-capabilities", null, BrokerOperation.Read,
            SpoolHttpTransport.StandardBudget,
            (status, body) => Expect.Json<AmqpCapabilitiesDto>(status, HttpStatusCode.OK, body), cancellationToken);

    public async Task<Guid> GetAmqpInstanceAsync(CancellationToken cancellationToken)
    {
        var capability = await GetAmqpCapabilitiesAsync(cancellationToken).ConfigureAwait(false);
        if (capability.Version != 1 || capability.Namespace != Namespace
            || !Guid.TryParseExact(capability.Instance, "D", out var instance) || instance == Guid.Empty)
            throw new SpoolProtocolException("The control endpoint does not support AMQP publish receipt recovery.",
                SpoolFailureOutcome.ReadFailed);
        return instance;
    }

    public Task<PublishReceipt> ReadAmqpReceiptAsync(Guid id, CancellationToken cancellationToken) =>
        _transport.ExecuteAsync(HttpMethod.Get, $"{_scope}/publish-receipts/{id:D}", null, BrokerOperation.Read,
            SpoolHttpTransport.StandardBudget, (status, body) =>
            {
                var receipt = Expect.Json<ReceiptDto>(status, HttpStatusCode.OK, body);
                return receipt.ToModel(receipt.Outcome == "created" ? HttpStatusCode.Created : HttpStatusCode.OK);
            }, cancellationToken);

    public Task<IReadOnlyList<LeasedMessage>> ReceiveAsync(DeliveryTarget target, ReceiveOptions options,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(target);
        ArgumentNullException.ThrowIfNull(options);
        int limit = BrokerValue.Limit(options.Limit, 16, nameof(options.Limit));
        long wait = BrokerValue.Milliseconds(options.Wait, 0, 30_000, nameof(options.Wait));
        return _transport.ExecuteAsync(HttpMethod.Post, $"{_scope}/receive",
            HttpJson.Snapshot(new ReceiveDto(TargetDto.From(target), limit, wait)),
            BrokerOperation.Consumer, options.Wait + SpoolHttpTransport.StandardBudget, (status, body) =>
            {
                var deliveries = Expect.Json<ReceiveResponseDto>(status, HttpStatusCode.OK, body).Deliveries;
                if (deliveries.Length > limit)
                    throw new JsonException();
                var messages = WireValue.Map(deliveries, delivery => delivery.ToModel(_address, Namespace, target, _time));
                if (messages.Select(message => message.DeliveryId).Distinct(StringComparer.Ordinal).Count() != messages.Count)
                    throw new JsonException();
                return messages;
            }, cancellationToken, longPoll: wait > 0);
    }

    public Task CompleteAsync(LeaseHandle lease, CancellationToken cancellationToken = default) =>
        SettleAsync(lease, CompleteSettlement, cancellationToken);

    public Task<IReadOnlyList<CompleteResult>> CompleteBatchAsync(IReadOnlyList<LeaseHandle> leases,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(leases);
        int count = BrokerValue.Limit(leases.Count, 16, nameof(leases));
        var ids = new HashSet<string>(StringComparer.Ordinal);
        var settlements = new BatchSettlementDto[count];
        var budget = SettlementBudget;
        for (int i = 0; i < settlements.Length; i++)
        {
            var lease = leases[i];
            RequireLeaseScope(lease);
            if (!ids.Add(lease.DeliveryId))
                throw new ArgumentException("The batch contains a duplicate delivery ID.", nameof(leases));
            settlements[i] = new(lease.DeliveryId, lease.Token);
            var remaining = lease.Remaining;
            if (remaining < budget)
                budget = remaining;
        }

        if (budget <= TimeSpan.Zero)
            return Task.FromException<IReadOnlyList<CompleteResult>>(new SpoolLeaseExpiredException());
        return _transport.ExecuteAsync(HttpMethod.Post, $"{_scope}/deliveries/complete-batch",
            HttpJson.Snapshot(new CompleteBatchDto(settlements)), BrokerOperation.Consumer, budget,
            (status, body) => ReadCompletedBatch(status, body, settlements), cancellationToken);
    }

    public Task AbandonAsync(LeaseHandle lease, CancellationToken cancellationToken = default) =>
        SettleAsync(lease, AbandonSettlement, cancellationToken);

    public Task DeadLetterAsync(LeaseHandle lease, CancellationToken cancellationToken = default) =>
        SettleAsync(lease, DeadLetterSettlement, cancellationToken);

    public Task<LeaseHandle> RenewAsync(LeaseHandle lease, CancellationToken cancellationToken = default) =>
        SettleAsync(lease, RenewSettlement, cancellationToken);

    private Task<TResult> SettleAsync<TResult>(LeaseHandle lease, SettlementOperation<TResult> operation,
        CancellationToken cancellationToken)
    {
        RequireLeaseScope(lease);
        var remaining = lease.Remaining;
        if (remaining <= TimeSpan.Zero)
            return Task.FromException<TResult>(new SpoolLeaseExpiredException());
        var budget = remaining < SettlementBudget ? remaining : SettlementBudget;
        return _transport.ExecuteAsync(HttpMethod.Post, $"{_scope}/deliveries/{lease.DeliveryId}/{operation.PathSegment}",
            HttpJson.Snapshot(new SettlementDto(lease.Token)), BrokerOperation.Consumer, budget,
            (status, body) => operation.ReadResponse(lease, status, body), cancellationToken);
    }

    private void RequireLeaseScope(LeaseHandle lease)
    {
        ArgumentNullException.ThrowIfNull(lease);
        if (lease.Namespace != Namespace || !lease.Broker.Equals(_address))
            throw new ArgumentException("The lease belongs to a different broker or namespace.", nameof(lease));
    }

    private static IReadOnlyList<CompleteResult> ReadCompletedBatch(
        HttpStatusCode status, ReadOnlyMemory<byte> body, BatchSettlementDto[] requested)
    {
        var results = Expect.Json<CompleteBatchResponseDto>(status, HttpStatusCode.OK, body).Results;
        if (results is null || results.Length != requested.Length)
            throw new JsonException();
        var completed = new CompleteResult[results.Length];
        for (int i = 0; i < results.Length; i++)
        {
            var entry = results[i];
            if (entry is null || entry.DeliveryId != requested[i].DeliveryId)
                throw new JsonException();
            var outcome = entry.Status switch
            {
                "completed" => CompleteStatus.Completed,
                "lease_lost" => CompleteStatus.LeaseLost,
                _ => throw new JsonException()
            };
            completed[i] = new(entry.DeliveryId, outcome);
        }
        return Array.AsReadOnly(completed);
    }

    private static bool ReadNoContent(LeaseHandle _, HttpStatusCode status, ReadOnlyMemory<byte> body) =>
        Expect.NoContent(status, body);

    private static LeaseHandle ReadRenewedLease(LeaseHandle lease, HttpStatusCode status, ReadOnlyMemory<byte> body)
    {
        var renewed = Expect.Json<LeaseDto>(status, HttpStatusCode.OK, body);
        if (!StringComparer.Ordinal.Equals(lease.Token, renewed.Token))
            throw new JsonException();
        return lease.WithConfirmedExpiry(WireValue.Time(renewed.ExpiresAtUnixMs));
    }

    private sealed record SettlementOperation<TResult>(
        string PathSegment,
        Func<LeaseHandle, HttpStatusCode, ReadOnlyMemory<byte>, TResult> ReadResponse);
}
