using System.Diagnostics;
using System.Net.Sockets;
using System.Security.Authentication;
using global::Amqp;
using global::Amqp.Framing;

namespace Spool.Client.Amqp;

public enum SpoolAmqpDisposition
{
    Accept,
    Reject,
    Release
}

public sealed record SpoolAmqpDelivery(DeliveryTarget Target, string MessageId, string Subject, string ContentType,
    ReadOnlyMemory<byte> Payload, IReadOnlyList<MessageHeader> Headers, string? CorrelationId, ulong AttemptCount);

public interface ISpoolAmqpConsumer
{
    Task RunAsync(Func<SpoolAmqpDelivery, CancellationToken, ValueTask<SpoolAmqpDisposition>> handler,
        CancellationToken cancellationToken = default);
}

public sealed class SpoolAmqpConsumer : ISpoolAmqpConsumer
{
    private static readonly TimeSpan HandlerBudget = TimeSpan.FromSeconds(25);
    private static readonly TimeSpan ReceiveInterval = TimeSpan.FromSeconds(20);
    private static readonly TimeSpan InitialBackoff = TimeSpan.FromMilliseconds(250);
    private static readonly TimeSpan MaximumBackoff = TimeSpan.FromSeconds(5);

    private readonly AmqpConnection _connection;
    private readonly DeliveryTarget _target;
    private int _running;

    public SpoolAmqpConsumer(Uri address, ICredentialProvider credentials, DeliveryTarget target)
        : this(address, credentials, target, new ConnectionFactory()) { }

    internal SpoolAmqpConsumer(Uri address, ICredentialProvider credentials, DeliveryTarget target, ConnectionFactory factory)
    {
        ArgumentNullException.ThrowIfNull(target);
        _connection = new AmqpConnection(address, credentials, factory);
        _target = target;
    }

    public async Task RunAsync(Func<SpoolAmqpDelivery, CancellationToken, ValueTask<SpoolAmqpDisposition>> handler,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(handler);
        if (Interlocked.Exchange(ref _running, 1) != 0)
            throw new InvalidOperationException("The AMQP consumer already has a running handler loop.");

        AmqpLink<ReceiverLink>? receiver = null;
        var backoff = InitialBackoff;
        try
        {
            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();
                Message message;
                try
                {
                    receiver ??= await OpenAsync(cancellationToken).ConfigureAwait(false);
                    receiver.Link.SetCredit(1, CreditMode.Manual);
                    message = await ReceiveAsync(receiver, cancellationToken).ConfigureAwait(false);
                }
                catch (Exception error) when (IsTransient(error))
                {
                    await AmqpConnection.CloseAsync(receiver?.Connection).ConfigureAwait(false);
                    receiver = null;
                    await Task.Delay(backoff, cancellationToken).ConfigureAwait(false);
                    backoff = TimeSpan.FromTicks(Math.Min(backoff.Ticks * 2, MaximumBackoff.Ticks));
                    continue;
                }
                catch (AmqpException error)
                {
                    throw new SpoolAmqpException("The AMQP consumer could not receive a delivery.",
                        SpoolFailureOutcome.ReadFailed, SpoolAmqpException.ErrorCondition(error));
                }

                catch (AuthenticationException)
                {
                    throw new SpoolAmqpException("The AMQP TLS handshake could not be authenticated.",
                        SpoolFailureOutcome.ReadFailed);
                }

                backoff = InitialBackoff;
                using (message)
                {
                    var started = Stopwatch.GetTimestamp();
                    var delivery = Decode(message, _target);
                    using var processing = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
                    processing.CancelAfter(HandlerBudget);
                    SpoolAmqpDisposition disposition;
                    try
                    {
                        disposition = await handler(delivery, processing.Token).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (processing.IsCancellationRequested
                        && !cancellationToken.IsCancellationRequested)
                    {
                        throw HandlerTimedOut();
                    }
                    if (Stopwatch.GetElapsedTime(started) >= HandlerBudget || processing.IsCancellationRequested)
                    {
                        cancellationToken.ThrowIfCancellationRequested();
                        throw HandlerTimedOut();
                    }

                    try
                    {
                        Settle(receiver.Link, message, disposition);
                    }
                    catch (Exception error) when (IsTransient(error))
                    {
                        // Recovery can redeliver the message when settlement could not reach the broker.
                        await AmqpConnection.CloseAsync(receiver.Connection).ConfigureAwait(false);
                        receiver = null;
                        await Task.Delay(backoff, cancellationToken).ConfigureAwait(false);
                    }
                    catch (AmqpException error)
                    {
                        throw new SpoolAmqpException("The AMQP settlement outcome is unknown.",
                            SpoolFailureOutcome.Unknown, SpoolAmqpException.ErrorCondition(error));
                    }
                }
            }
        }
        finally
        {
            try
            {
                await AmqpConnection.CloseAsync(receiver?.Connection).ConfigureAwait(false);
            }
            finally
            {
                Volatile.Write(ref _running, 0);
            }
        }
    }

    private Task<AmqpLink<ReceiverLink>> OpenAsync(CancellationToken cancellationToken)
    {
        var source = _target.Kind == DeliveryTargetKind.Queue
            ? "queue:" + _target.Name
            : $"subscription:{_target.Topic}/{_target.Name}";
        return _connection.OpenAsync((session, attached) => new ReceiverLink(session, "spool-consumer",
            new Source { Address = source }, attached), null, cancellationToken);
    }

    internal static async Task<Message> ReceiveAsync(AmqpLink<ReceiverLink> receiver, CancellationToken cancellationToken)
    {
        while (!receiver.Link.IsClosed)
        {
            var delivery = await receiver.Link.ReceiveAsync(ReceiveInterval)
                .WaitAsync(cancellationToken).ConfigureAwait(false);
            if (delivery is not null)
                return delivery;
            // A receive timeout retains its outstanding credit on this link.
        }

        throw new AmqpException(receiver.Link.Error ?? new Error(ErrorCode.DetachForced));
    }

    internal static SpoolAmqpDelivery Decode(Message message, DeliveryTarget target)
    {
        if (message.Properties is not { Subject: { } subject, ContentType: { } contentType } properties
            || properties.GetMessageId() is not ulong { } id || id == 0
            || message.BodySection is not Data { Binary: { } body })
            throw new SpoolAmqpException("The broker returned an invalid AMQP delivery.", SpoolFailureOutcome.ReadFailed);

        var headers = new List<MessageHeader>();
        if (message.ApplicationProperties is { } applicationProperties)
        {
            foreach (var entry in applicationProperties.Map)
            {
                if (entry.Key is not string name || entry.Value is not string value)
                    throw new SpoolAmqpException("The broker returned an invalid AMQP message header.", SpoolFailureOutcome.ReadFailed);
                headers.Add(new MessageHeader(name, value));
            }
        }

        return new SpoolAmqpDelivery(target, id.ToString(System.Globalization.CultureInfo.InvariantCulture), subject,
            contentType, body.ToArray(), headers.AsReadOnly(), properties.GetCorrelationId() as string,
            (ulong)(message.Header?.DeliveryCount ?? 0) + 1);
    }

    private static void Settle(ReceiverLink receiver, Message message, SpoolAmqpDisposition disposition)
    {
        if (receiver.IsClosed)
            throw new AmqpException(receiver.Error ?? new Error(ErrorCode.DetachForced));

        switch (disposition)
        {
            case SpoolAmqpDisposition.Accept: receiver.Accept(message); break;
            case SpoolAmqpDisposition.Reject: receiver.Reject(message); break;
            case SpoolAmqpDisposition.Release: receiver.Release(message); break;
            default: throw new ArgumentOutOfRangeException(nameof(disposition));
        }
    }

    private static SpoolAmqpException HandlerTimedOut() =>
        new("The AMQP handler exceeded its settlement budget.", SpoolFailureOutcome.NotSubmitted);

    internal static bool IsTransient(Exception error) =>
        error is IOException or TimeoutException or SocketException or ObjectDisposedException
        || error is AmqpException amqp && SpoolAmqpException.ErrorCondition(amqp) is
            "amqp:connection:forced" or "amqp:link:detach-forced" or "amqp:resource-limit-exceeded" or "amqp:internal-error";
}
