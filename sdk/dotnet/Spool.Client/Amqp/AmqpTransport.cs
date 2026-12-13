using Microsoft.Extensions.Logging;
using Spool.Client.Protocol;
using global::Amqp;

namespace Spool.Client.Amqp;

internal sealed class AmqpTransport(Func<ConnectionFactory> factory)
{
    internal AmqpTransport() : this(static () => new ConnectionFactory()) { }

    internal AmqpPublisher CreatePublisher(SpoolTransportSettings settings, ICredentialProvider credential,
        IAmqpControl control, TimeProvider time, ILogger<AmqpPublisher> logger) =>
        new(new AmqpSender(settings.Address, credential, factory(), settings.Namespace,
            (reply, ct) => AmqpCapability.VerifyAsync(reply, control, ct)), control, time, logger);

    internal AmqpConsumer CreateConsumer(SpoolTransportSettings settings, ICredentialProvider credential,
        IAmqpControl control, DeliveryTarget target, ConsumerOptions options, TimeProvider time, ILogger<AmqpConsumer> logger) =>
        new(new AmqpConnection(settings.Address, credential, factory()), settings, control, target, options, time, logger);
}

internal static class AmqpDiagnostics
{
    internal static string Condition(string? condition) => condition switch
    {
        "amqp:unauthorized-access" or "amqp:resource-limit-exceeded" or "amqp:not-found"
            or "amqp:connection:forced" or "amqp:link:detach-forced" or "amqp:not-allowed"
            or "amqp:internal-error" or "amqp:precondition-failed" or "amqp:decode-error"
            or "amqp:invalid-field" or "amqp:not-implemented" => condition,
        _ => "unspecified"
    };
}
