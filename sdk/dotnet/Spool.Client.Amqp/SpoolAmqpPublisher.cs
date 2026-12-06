using System.Net.Sockets;
using System.Security.Authentication;
using global::Amqp;
using global::Amqp.Framing;
using global::Amqp.Handler;

namespace Spool.Client.Amqp;

public interface ISpoolAmqpPublisher : IAsyncDisposable
{
    Task PublishAsync(PublishMessage message, CancellationToken cancellationToken = default);
}

public sealed class SpoolAmqpPublisher : ISpoolAmqpPublisher
{
    private readonly AmqpConnection _connection;
    private readonly SemaphoreSlim _gate = new(1, 1);
    private AmqpLink<SenderLink>? _sender;
    private PublishTarget? _target;
    private bool _disposed;

    public SpoolAmqpPublisher(Uri address, ICredentialProvider credentials)
        : this(address, credentials, new ConnectionFactory()) { }

    internal SpoolAmqpPublisher(Uri address, ICredentialProvider credentials, ConnectionFactory factory)
        => _connection = new AmqpConnection(address, credentials, factory);

    public async Task PublishAsync(PublishMessage message, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(message);
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            using var packet = Encode(message);
            var sender = await GetSenderAsync(message.Target, cancellationToken).ConfigureAwait(false);
            cancellationToken.ThrowIfCancellationRequested();

            var disposition = new TaskCompletionSource<Outcome>(TaskCreationOptions.RunContinuationsAsynchronously);
            try
            {
                // A close can also trigger a synthetic outcome in the library callback.
                // Only dispositions observed on the wire can confirm a publish.
                sender.Link.Send(packet, static (_, _, _, _) => { }, disposition);
                await Task.WhenAny(disposition.Task, sender.Closed)
                    .WaitAsync(AmqpConnection.OperationTimeout, cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                await ResetAsync().ConfigureAwait(false);
                throw new SpoolAmqpPublishCanceledException(cancellationToken);
            }
            catch (Exception error) when (error is AmqpException or IOException or SocketException
                or TimeoutException or ObjectDisposedException)
            {
                await ResetAsync().ConfigureAwait(false);
                throw UnknownPublish();
            }

            if (disposition.Task.IsCompletedSuccessfully)
            {
                if (disposition.Task.Result is Accepted)
                    return;
                if (disposition.Task.Result is Rejected rejected)
                    throw new SpoolAmqpException("The broker rejected the AMQP publish.",
                        SpoolFailureOutcome.Rejected, rejected.Error?.Condition?.ToString());
            }

            await ResetAsync().ConfigureAwait(false);
            throw UnknownPublish();
        }
        finally
        {
            _gate.Release();
        }
    }

    public async ValueTask DisposeAsync()
    {
        await _gate.WaitAsync().ConfigureAwait(false);
        try
        {
            _disposed = true;
            await ResetAsync().ConfigureAwait(false);
        }
        finally
        {
            _gate.Release();
        }
    }

    private async Task<AmqpLink<SenderLink>> GetSenderAsync(PublishTarget target, CancellationToken cancellationToken)
    {
        if (_sender is { Link.IsClosed: false, Connection.IsClosed: false, Closed.IsCompleted: false } sender && _target == target)
            return sender;

        await ResetAsync().ConfigureAwait(false);
        var address = (target.Kind == PublishTargetKind.Queue ? "queue:" : "topic:") + target.Name;
        try
        {
            _sender = await _connection.OpenAsync((session, attached) => new SenderLink(session, "spool-publisher",
                new Attach { Target = new Target { Address = address }, SndSettleMode = SenderSettleMode.Unsettled },
                attached), WireDispositions.Instance, cancellationToken).ConfigureAwait(false);
            _target = target;
            return _sender;
        }
        catch (AmqpException error)
        {
            throw new SpoolAmqpException("The AMQP publisher could not attach.", SpoolFailureOutcome.NotSubmitted,
                SpoolAmqpException.ErrorCondition(error));
        }
        catch (Exception error) when (error is IOException or TimeoutException or
            SocketException or AuthenticationException)
        {
            throw new SpoolAmqpException("The AMQP publisher could not connect.", SpoolFailureOutcome.NotSubmitted);
        }
    }

    private async Task ResetAsync()
    {
        var connection = _sender?.Connection;
        _sender = null;
        _target = null;
        await AmqpConnection.CloseAsync(connection).ConfigureAwait(false);
    }

    private static SpoolAmqpException UnknownPublish() =>
        new("The connection ended or timed out before the broker confirmed the AMQP publish.",
            SpoolFailureOutcome.Unknown);

    private static Message Encode(PublishMessage input)
    {
        ArgumentNullException.ThrowIfNull(input.Target);
        if (input.Payload.Length > 256 * 1024)
            throw new ArgumentOutOfRangeException(nameof(input), "AMQP payloads are limited to 256 KiB.");
        ArgumentException.ThrowIfNullOrEmpty(input.Subject);
        ArgumentException.ThrowIfNullOrEmpty(input.ContentType);
        ArgumentNullException.ThrowIfNull(input.Headers);
        if (input.Headers.Count > 32)
            throw new ArgumentException("AMQP messages support at most 32 headers.", nameof(input));

        var properties = new ApplicationProperties();
        foreach (var header in input.Headers)
        {
            if (header is null || string.IsNullOrEmpty(header.Name) || header.Value is null
                || header.Name.Equals("spool-deduplication-key", StringComparison.OrdinalIgnoreCase)
                || properties.Map.ContainsKey(header.Name))
                throw new ArgumentException("Invalid, duplicate or reserved AMQP header.", nameof(input));
            properties[header.Name] = header.Value;
        }

        if (input.DeduplicationKey is not null)
            properties["spool-deduplication-key"] = input.DeduplicationKey;

        Header? headerSection = null;
        if (input.TimeToLive is { } ttl)
        {
            if (ttl < TimeSpan.FromSeconds(1) || ttl > TimeSpan.FromDays(7)
                || ttl.Ticks % TimeSpan.TicksPerMillisecond != 0)
                throw new ArgumentOutOfRangeException(nameof(input), "Use a TTL from 1 second to 7 days in whole milliseconds.");
            headerSection = new Header { Ttl = (uint)(ttl.Ticks / TimeSpan.TicksPerMillisecond) };
        }

        return new Message
        {
            Header = headerSection,
            Properties = new Properties
            {
                Subject = input.Subject,
                ContentType = input.ContentType,
                CorrelationId = input.CorrelationId
            },
            ApplicationProperties = properties,
            BodySection = new Data { Binary = input.Payload.ToArray() }
        };
    }

    private sealed class WireDispositions : IHandler
    {
        internal static readonly WireDispositions Instance = new();

        public bool CanHandle(EventId id) => id == EventId.DeliveryStateChanged;

        public void Handle(Event protocolEvent)
        {
            if (protocolEvent.Context is IDelivery { State: Outcome outcome, UserToken: TaskCompletionSource<Outcome> completion })
                completion.TrySetResult(outcome);
        }
    }
}
