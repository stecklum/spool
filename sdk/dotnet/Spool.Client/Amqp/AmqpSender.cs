using System.Net.Sockets;
using System.Security.Authentication;
using global::Amqp;
using global::Amqp.Framing;
using global::Amqp.Handler;
using global::Amqp.Types;

namespace Spool.Client.Amqp;

internal sealed class AmqpSender : IAsyncDisposable
{
    private readonly AmqpConnection _connection;
    private readonly SemaphoreSlim _gate = new(1, 1);
    private const int LinkLimit = 4;
    private readonly Dictionary<PublishTarget, (AmqpLink<SenderLink> Sender, long LastUsed)> _senders = [];
    private readonly string _namespace;
    private readonly Func<Attach, CancellationToken, Task> _verify;
    private Connection? _active;
    private Session? _session;
    private long _sequence;
    private bool _disposed;

    internal AmqpSender(Uri address, ICredentialProvider credentials, ConnectionFactory factory,
        string @namespace, Func<Attach, CancellationToken, Task> verify)
    {
        _connection = new AmqpConnection(address, credentials, factory);
        _namespace = @namespace;
        _verify = verify;
    }

    internal async Task<Attach> PublishAsync(PublishMessage message, Guid receiptId, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(message);
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            using var packet = Encode(message, receiptId);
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
                throw new AmqpTransferCanceledException(cancellationToken);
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
                    return sender.Response;
                if (disposition.Task.Result is Rejected rejected)
                    throw new AmqpTransferException("The broker rejected the AMQP publish.",
                        SpoolFailureOutcome.Rejected, rejected.Error?.Condition?.ToString(), rejected.Error?.Description);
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
        var use = ++_sequence;
        if (_active is { IsClosed: false } && _session is { IsClosed: false })
        {
            if (_senders.TryGetValue(target, out var cached)
                && cached.Sender is { Link.IsClosed: false, Closed.IsCompleted: false })
            {
                _senders[target] = (cached.Sender, use);
                return cached.Sender;
            }
            _senders.Remove(target);
        }
        else
        {
            await ResetAsync().ConfigureAwait(false);
        }

        using var budget = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        budget.CancelAfter(AmqpConnection.OperationTimeout);
        try
        {
            if (_active is null)
            {
                _active = await _connection.ConnectAsync(WireDispositions.Instance, budget.Token).ConfigureAwait(false);
                _session = new Session(_active);
            }

            if (_senders.Count == LinkLimit)
            {
                var oldest = _senders.MinBy(entry => entry.Value.LastUsed);
                _senders.Remove(oldest.Key);
                await oldest.Value.Sender.Link.CloseAsync(TimeSpan.FromSeconds(1)).WaitAsync(budget.Token)
                    .ConfigureAwait(false);
            }

            var address = (target.Kind == PublishTargetKind.Queue ? "queue:" : "topic:") + target.Name;
            var sender = await AmqpConnection.AttachAsync(_active, _session!,
                (session, attached) => new SenderLink(session, $"spool-publisher-{use}", new Attach
                {
                    Target = new Target { Address = address },
                    SndSettleMode = SenderSettleMode.Unsettled,
                    Properties = AmqpCapability.Properties(_namespace)
                }, attached), budget.Token).ConfigureAwait(false);
            await _verify(sender.Response, budget.Token).ConfigureAwait(false);
            _senders.Add(target, (sender, use));
            return sender;
        }
        catch (AmqpException error)
        {
            await ResetAsync().ConfigureAwait(false);
            throw new AmqpTransferException("The AMQP publisher could not attach.", SpoolFailureOutcome.NotSubmitted,
                AmqpTransferException.ErrorCondition(error));
        }
        catch (AmqpAuthenticationUnavailableException error)
        {
            await ResetAsync().ConfigureAwait(false);
            throw new AmqpTransferException(error.Message, SpoolFailureOutcome.NotSubmitted,
                "amqp:internal-error");
        }
        catch (AmqpWebSocketUpgradeException error)
        {
            await ResetAsync().ConfigureAwait(false);
            throw new AmqpTransferException(error.Message, SpoolFailureOutcome.NotSubmitted);
        }
        catch (Exception error) when (error is IOException or TimeoutException or SocketException or AuthenticationException
            || error is OperationCanceledException && !cancellationToken.IsCancellationRequested)
        {
            await ResetAsync().ConfigureAwait(false);
            throw new AmqpTransferException(error is AuthenticationException
                ? "The AMQP TLS handshake could not be authenticated."
                : "The AMQP publisher could not connect or attach within its time budget.", SpoolFailureOutcome.NotSubmitted);
        }
        catch
        {
            await ResetAsync().ConfigureAwait(false);
            throw;
        }
    }

    private async Task ResetAsync()
    {
        var connection = _active;
        _active = null;
        _session = null;
        _senders.Clear();
        await AmqpConnection.CloseAsync(connection).ConfigureAwait(false);
    }

    private static AmqpTransferException UnknownPublish() =>
        new("The connection ended or timed out before the broker confirmed the AMQP publish.",
            SpoolFailureOutcome.Unknown);

    private static Message Encode(PublishMessage input, Guid receiptId)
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
                || properties.Map.ContainsKey(header.Name))
                throw new ArgumentException("Invalid or duplicate AMQP header.", nameof(input));
            properties[header.Name] = header.Value;
        }

        if (input.DeduplicationKey is not null)
            properties[MessagePublisher.DeduplicationProperty] = input.DeduplicationKey;

        Header? headerSection = null;
        if (input.TimeToLive is { } ttl)
        {
            if (ttl < TimeSpan.FromSeconds(1) || ttl > TimeSpan.FromDays(7)
                || ttl.Ticks % TimeSpan.TicksPerMillisecond != 0)
                throw new ArgumentOutOfRangeException(nameof(input), "Use a TTL from 1 second to 7 days in whole milliseconds.");
            headerSection = new Header { Ttl = (uint)(ttl.Ticks / TimeSpan.TicksPerMillisecond) };
        }

        var annotations = new MessageAnnotations { [new Symbol("x-opt-spool-receipt-id")] = receiptId.ToString("D") };
        if (input.OrderingKey is { } key)
            annotations[new Symbol("x-opt-spool-ordering-key")] = key;
        if (input.ScheduledAt is { } time)
            annotations[new Symbol("x-opt-spool-scheduled-at")] = time.ToUnixTimeMilliseconds();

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
            MessageAnnotations = annotations,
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
