using System.Globalization;
using System.Net;
using System.Net.Sockets;
using System.Security.Authentication;
using System.Text.Json;
using Microsoft.Extensions.Logging;
using Spool.Client.Protocol;
using global::Amqp;
using global::Amqp.Framing;
using global::Amqp.Types;

namespace Spool.Client.Amqp;

internal sealed class AmqpConsumer(AmqpConnection connection, SpoolTransportSettings settings,
    IAmqpControl control, DeliveryTarget target, ConsumerOptions options, TimeProvider time, ILogger logger)
{
    // A restarting proxy can reject an upgrade before SASL. Bound this separately
    // so interleaved connection failures cannot mask a persistent proxy rejection.
    private const int MaxForbiddenUpgradeRetries = 6;

    internal async Task RunAsync<T>(Func<MessageContext<T>, CancellationToken, Task> handler, CancellationToken stopping)
    {
        using var processing = new CancellationTokenSource();
        using var stop = stopping.Register(() => processing.CancelAfter(options.DrainTimeout));
        LeaseCoordinator? coordinator = null;
        AmqpLink<ReceiverLink>? receiver = null;
        int failures = 0;
        int forbiddenRetries = 0;
        try
        {
            while (!stopping.IsCancellationRequested)
            {
                try
                {
                    if (receiver is null)
                    {
                        receiver = await OpenAsync(stopping).ConfigureAwait(false);
                        var instance = await AmqpCapability.VerifyAsync(receiver.Response, control,
                            stopping, reconnectOnTemporaryFailure: true).ConfigureAwait(false);
                        coordinator = new LeaseCoordinator(control.ForAmqpInstance(instance), options, time, logger);
                        forbiddenRetries = 0;
                    }

                    stopping.ThrowIfCancellationRequested();
                    receiver.Link.SetCredit(1, CreditMode.Manual);
                    using var packet = await ReceiveAsync(receiver, stopping).ConfigureAwait(false);
                    var delivery = Decode(packet);
                    failures = 0;
                    var confirmed = await coordinator!.ProcessAsync(delivery, handler, processing.Token).ConfigureAwait(false);

                    if (confirmed)
                    {
                        receiver.Link.Accept(packet);
                        continue;
                    }

                    if (!stopping.IsCancellationRequested)
                        logger.LogWarning("AMQP delivery settlement was not confirmed. Broker lease recovery will resume delivery if needed.");
                    await AmqpConnection.CloseAsync(receiver.Connection).ConfigureAwait(false);
                    receiver = null;
                }
                catch (Exception error) when (ShouldReconnect(error, forbiddenRetries))
                {
                    stopping.ThrowIfCancellationRequested();
                    await AmqpConnection.CloseAsync(receiver?.Connection).ConfigureAwait(false);
                    receiver = null;
                    failures = Math.Min(5, failures + 1);
                    if (error is AmqpWebSocketUpgradeException { StatusCode: HttpStatusCode.Forbidden })
                    {
                        forbiddenRetries++;
                        logger.LogWarning("AMQP WebSocket upgrade returned HTTP 403. Retrying {Retry}/{Limit}.",
                            forbiddenRetries, MaxForbiddenUpgradeRetries);
                    }
                    else if (error is AmqpWebSocketUpgradeException upgrade)
                        logger.LogWarning("AMQP receive will reconnect. {UpgradeFailure}", upgrade.Message);
                    else
                        logger.LogWarning("AMQP receive will reconnect after {FailureType}. Broker condition {Condition}.",
                            error.GetType().Name, AmqpDiagnostics.Condition((error as AmqpException)?.Error?.Condition?.ToString()));
                    await Task.Delay(RetryPolicy.Delay(failures), time, stopping).ConfigureAwait(false);
                }
                catch (AmqpWebSocketUpgradeException error)
                {
                    stopping.ThrowIfCancellationRequested();
                    throw new SpoolProtocolException(error.Message, SpoolFailureOutcome.ReadFailed, error.StatusCode);
                }
                catch (AmqpException error)
                {
                    throw new SpoolProtocolException(
                        $"The AMQP consumer could not attach or receive. Condition: {AmqpDiagnostics.Condition(AmqpTransferException.ErrorCondition(error))}.",
                        SpoolFailureOutcome.ReadFailed);
                }
                catch (AuthenticationException)
                {
                    throw new SpoolProtocolException("The AMQP TLS handshake could not be authenticated.", SpoolFailureOutcome.ReadFailed);
                }
            }
        }
        catch (OperationCanceledException) when (stopping.IsCancellationRequested) { }
        finally
        {
            await AmqpConnection.CloseAsync(receiver?.Connection).ConfigureAwait(false);
        }
    }

    private Task<AmqpLink<ReceiverLink>> OpenAsync(CancellationToken token)
    {
        var source = target.Kind == DeliveryTargetKind.Queue
            ? "queue:" + target.Name
            : $"subscription:{target.Topic}/{target.Name}";
        return connection.OpenAsync((session, attached) => new ReceiverLink(session, "spool-consumer",
            new Attach
            {
                Source = new Source { Address = source },
                Properties = AmqpCapability.Properties(settings.Namespace)
            }, attached), null, token);
    }

    private static async Task<Message> ReceiveAsync(AmqpLink<ReceiverLink> receiver, CancellationToken token)
    {
        while (!receiver.Link.IsClosed)
        {
            var delivery = await receiver.Link.ReceiveAsync(TimeSpan.FromSeconds(20)).WaitAsync(token).ConfigureAwait(false);
            if (delivery is not null)
                return delivery;
            // Keep the existing credit after an idle receive timeout.
        }
        throw new AmqpException(receiver.Link.Error ?? new Error(ErrorCode.DetachForced));
    }

    private static bool ShouldReconnect(Exception error, int forbiddenRetries) =>
        error is IOException or TimeoutException or SocketException or ObjectDisposedException
            or AmqpWebSocketUpgradeException { IsTransient: true }
        || error is AmqpWebSocketUpgradeException { StatusCode: HttpStatusCode.Forbidden }
            && forbiddenRetries < MaxForbiddenUpgradeRetries
        || AmqpCapability.IsTemporary(error)
        || error is AmqpException amqp && AmqpTransferException.ErrorCondition(amqp) is
            "amqp:connection:forced" or "amqp:link:detach-forced" or "amqp:resource-limit-exceeded" or "amqp:internal-error";

    private LeasedMessage Decode(Message packet)
    {
        try
        {
            if (packet.Properties is not { Subject: { } subject, ContentType: { } contentType } properties
                || properties.GetMessageId() is not ulong id || id == 0
                || packet.BodySection is not Data { Binary: { } payload })
                throw new JsonException();

            var headers = new List<MessageHeader>();
            if (packet.ApplicationProperties is { } applicationProperties)
            {
                foreach (var entry in applicationProperties.Map)
                {
                    if (entry.Key is not string name || entry.Value is not string value)
                        throw new JsonException();
                    headers.Add(new MessageHeader(name, value));
                }
            }

            var lease = new LeaseDto
            {
                Token = Required<string>(packet, "x-opt-spool-lease-token"),
                ExpiresAtUnixMs = Required<long>(packet, "x-opt-spool-lease-expires")
            }.ToModel(settings.ControlAddress!, settings.Namespace, Required<string>(packet, "x-opt-spool-delivery-id"), time);
            var originalTarget = target.Kind == DeliveryTargetKind.Queue
                ? PublishTarget.Queue(target.Name) : PublishTarget.Topic(target.Topic!);
            var ttl = Annotation(packet, "x-opt-spool-ttl-ms") switch
            {
                ulong value when value <= long.MaxValue => WireValue.Ttl((long)value),
                null => (TimeSpan?)null,
                _ => throw new JsonException()
            };
            var deduplicationKey = Annotation(packet, "x-opt-spool-deduplication-key") switch
            {
                string value => value,
                null => null,
                _ => throw new JsonException()
            };
            var message = new BrokerMessage(WireValue.Id(id.ToString(CultureInfo.InvariantCulture)), originalTarget,
                subject, contentType, payload.ToArray(), headers.AsReadOnly(), properties.GetCorrelationId() as string,
                deduplicationKey, ttl, WireValue.Time(Required<long>(packet, "x-opt-spool-accepted-at")))
            {
                OrderingKey = Annotation(packet, "x-opt-spool-ordering-key") switch
                {
                    string value => value,
                    null => null,
                    _ => throw new JsonException()
                }
            };
            return new(target, lease, WireValue.Attempts((ulong)(packet.Header?.DeliveryCount ?? 0) + 1), message);
        }
        catch (JsonException)
        {
            throw new SpoolProtocolException("The broker returned invalid AMQP delivery metadata.", SpoolFailureOutcome.ReadFailed);
        }
    }

    private static T Required<T>(Message packet, string name) =>
        Annotation(packet, name) is T value ? value : throw new JsonException();

    private static object? Annotation(Message packet, string name)
    {
        var key = new Symbol(name);
        return packet.MessageAnnotations is { } annotations && annotations.Map.ContainsKey(key) ? annotations[key] : null;
    }
}
