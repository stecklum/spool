using Spool.Client.Protocol;
using global::Amqp.Framing;
using global::Amqp.Types;

namespace Spool.Client.Amqp;

internal static class AmqpCapability
{
    internal static Fields Properties(string scope) => new()
    {
        [new Symbol("spool-sdk-version")] = "1",
        [new Symbol("spool-namespace")] = scope
    };

    internal static async Task<Guid> VerifyAsync(Attach reply, IAmqpControl control, CancellationToken token,
        bool reconnectOnTemporaryFailure = false)
    {
        var fields = reply.Properties;
        var instance = Read(fields, "spool-instance");
        var application = Read(fields, "spool-application");
        if (Read(fields, "spool-sdk-version") != "1" || Read(fields, "spool-namespace") != control.Namespace
            || !Guid.TryParseExact(instance, "D", out var id) || string.IsNullOrEmpty(application))
            throw new SpoolProtocolException("The AMQP broker does not support the AMQP receipt and settlement capability for this namespace.",
                SpoolFailureOutcome.NotSubmitted);

        AmqpCapabilitiesDto capabilities;
        try
        {
            capabilities = await control.GetAmqpCapabilitiesAsync(token).ConfigureAwait(false);
        }
        catch (SpoolException error) when (!reconnectOnTemporaryFailure || !IsTemporary(error))
        {
            throw new SpoolProtocolException("Could not verify the AMQP control endpoint with the configured credential.",
                SpoolFailureOutcome.NotSubmitted, (error as SpoolApiException)?.StatusCode);
        }

        if (capabilities.Version != 1 || capabilities.Instance != instance
            || capabilities.Namespace != control.Namespace || capabilities.Application != application)
            throw new SpoolProtocolException("The AMQP and control endpoints resolve to different broker instances or identities.",
                SpoolFailureOutcome.NotSubmitted);
        return id;
    }

    internal static Guid Instance(Attach reply) => Guid.ParseExact(Read(reply.Properties, "spool-instance")!, "D");

    internal static bool IsTemporary(Exception error) => error is SpoolRateLimitedException or SpoolCredentialException
        || error is SpoolException spool && RetryPolicy.IsTemporary(spool);

    private static string? Read(Fields? fields, string name)
    {
        var key = new Symbol(name);
        return fields is not null && fields.ContainsKey(key) ? fields[key] as string : null;
    }
}
