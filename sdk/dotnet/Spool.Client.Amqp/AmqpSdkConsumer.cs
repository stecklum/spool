using System.Security.Authentication;
using System.Text.Json;
using Microsoft.Extensions.Logging;
using Spool.Client.Protocol;
using global::Amqp;
using global::Amqp.Framing;
using global::Amqp.Types;

namespace Spool.Client.Amqp;

internal sealed class AmqpSdkConsumer(AmqpConnection connection, SpoolTransportSettings settings,
    SpoolClient control, DeliveryTarget target, ConsumerOptions options, TimeProvider time, ILogger logger)
{
    internal async Task RunAsync<T>(Func<MessageContext<T>, CancellationToken, Task> handler, CancellationToken stopping)
    {
        using var processing = new CancellationTokenSource();
        using var stop = stopping.Register(() => processing.CancelAfter(options.DrainTimeout));
        LeaseCoordinator? coordinator = null;
        AmqpLink<ReceiverLink>? receiver = null;
        int failures = 0;
        try
        {
            while (!stopping.IsCancellationRequested)
            {
                try
                {
                    if (receiver is null)
                    {
                        receiver = await OpenAsync(stopping).ConfigureAwait(false);
                        var instance = await AmqpSdkCapability.VerifyAsync(receiver.Response, control,
                            stopping, reconnectOnTemporaryFailure: true).ConfigureAwait(false);
                        coordinator = new LeaseCoordinator(control.ForAmqpInstance(instance), options, time, logger);
                    }

                    stopping.ThrowIfCancellationRequested();
                    receiver.Link.SetCredit(1, CreditMode.Manual);
                    using var packet = await SpoolAmqpConsumer.ReceiveAsync(receiver, stopping).ConfigureAwait(false);
                    var delivery = Decode(packet);
                    failures = 0;
                    var confirmed = await coordinator!.ProcessAsync(delivery, ct =>
                    {
                        var payload = JsonSerializer.Deserialize<T>(delivery.Message.Payload.Span, MessageJson.Options)
                            ?? throw new JsonException();
                        return handler(new MessageContext<T>(settings.Namespace, delivery, payload), ct);
                    }, processing.Token).ConfigureAwait(false);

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
                catch (Exception error) when (!stopping.IsCancellationRequested
                    && (SpoolAmqpConsumer.IsTransient(error) || AmqpSdkCapability.IsTemporary(error)))
                {
                    await AmqpConnection.CloseAsync(receiver?.Connection).ConfigureAwait(false);
                    receiver = null;
                    failures = Math.Min(5, failures + 1);
                    logger.LogWarning("AMQP receive will reconnect after {FailureType}. Broker condition {Condition}.",
                        error.GetType().Name, AmqpDiagnostics.Condition((error as AmqpException)?.Error?.Condition?.ToString()));
                    await Task.Delay(RetryPolicy.Delay(failures), time, stopping).ConfigureAwait(false);
                }
                catch (Exception error) when (stopping.IsCancellationRequested && SpoolAmqpConsumer.IsTransient(error))
                {
                    break;
                }
                catch (AmqpException error)
                {
                    throw new SpoolProtocolException(
                        $"The AMQP consumer could not attach or receive. Condition: {AmqpDiagnostics.Condition(SpoolAmqpException.ErrorCondition(error))}.",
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
        return connection.OpenAsync((session, attached) => new ReceiverLink(session, "spool-sdk-consumer",
            new Attach
            {
                Source = new Source { Address = source },
                Properties = AmqpSdkCapability.Properties(settings.Namespace)
            }, attached), null, token);
    }

    private LeasedMessage Decode(Message packet)
    {
        var wire = SpoolAmqpConsumer.Decode(packet, target);
        try
        {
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
            var message = new BrokerMessage(wire.MessageId, originalTarget, wire.Subject, wire.ContentType, wire.Payload,
                wire.Headers, wire.CorrelationId, deduplicationKey, ttl,
                WireValue.Time(Required<long>(packet, "x-opt-spool-accepted-at")));
            return new(target, lease, WireValue.Attempts(wire.AttemptCount), message);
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
