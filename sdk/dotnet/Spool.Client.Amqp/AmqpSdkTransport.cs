using System.Net;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Spool.Client.Protocol;
using global::Amqp;
using global::Amqp.Framing;
using global::Amqp.Types;

namespace Spool.Client.Amqp;

public static class AmqpServiceCollectionExtensions
{
    /// <summary>Registers the optional AMQPS transport for the shared Spool SDK.</summary>
    public static IServiceCollection AddSpoolAmqp(this IServiceCollection services) =>
        services.AddSpoolAmqp(static () => new ConnectionFactory());

    internal static IServiceCollection AddSpoolAmqp(this IServiceCollection services, Func<ConnectionFactory> factory)
    {
        ArgumentNullException.ThrowIfNull(services);
        services.TryAddSingleton<IAmqpSdkTransport>(new AmqpSdkTransport(factory));
        return services;
    }
}

internal sealed class AmqpSdkTransport(Func<ConnectionFactory> factory) : IAmqpSdkTransport
{
    public IAmqpSdkPublisher CreatePublisher(SpoolTransportSettings settings, ICredentialProvider credential,
        IServiceProvider services)
    {
        var control = settings.HttpClient(services, credential);
        return new AmqpSdkPublisher(
            new SpoolAmqpPublisher(settings.Address, credential, factory(), settings.Namespace,
                (reply, ct) => AmqpSdkCapability.VerifyAsync(reply, control, ct)),
            control, services.GetRequiredService<TimeProvider>(),
            services.GetService<ILogger<AmqpSdkPublisher>>() ?? NullLogger<AmqpSdkPublisher>.Instance);
    }

    public Task RunConsumerAsync<T>(SpoolTransportSettings settings, ICredentialProvider credential, DeliveryTarget target,
        ConsumerOptions options, IServiceProvider services, Func<MessageContext<T>, CancellationToken, Task> handler,
        CancellationToken stoppingToken) =>
        new AmqpSdkConsumer(new AmqpConnection(settings.Address, credential, factory()), settings,
            settings.HttpClient(services, credential), target, options, services.GetRequiredService<TimeProvider>(),
            services.GetService<ILogger<AmqpSdkConsumer>>() ?? NullLogger<AmqpSdkConsumer>.Instance)
        .RunAsync(handler, stoppingToken);
}

internal static class AmqpSdkCapability
{
    internal static Fields Properties(string scope) => new()
    {
        [new Symbol("spool-sdk-version")] = "1",
        [new Symbol("spool-namespace")] = scope
    };

    internal static async Task<Guid> VerifyAsync(Attach reply, SpoolClient control, CancellationToken token,
        bool reconnectOnTemporaryFailure = false)
    {
        var fields = reply.Properties;
        var instance = Read(fields, "spool-instance");
        var application = Read(fields, "spool-application");
        if (Read(fields, "spool-sdk-version") != "1" || Read(fields, "spool-namespace") != control.Namespace
            || !Guid.TryParseExact(instance, "D", out var id) || string.IsNullOrEmpty(application))
            throw new SpoolProtocolException("The AMQP broker does not support shared SDK receipts and settlement for this namespace.",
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

    internal static bool IsTemporary(Exception error) => error is SpoolRateLimitedException
        || error is SpoolException spool && RetryPolicy.IsTemporary(spool);

    private static string? Read(Fields? fields, string name)
    {
        var key = new Symbol(name);
        return fields is not null && fields.ContainsKey(key) ? fields[key] as string : null;
    }
}

internal sealed class AmqpSdkPublisher(
    Func<PublishMessage, Guid, CancellationToken, Task<Guid>> submit,
    Func<Guid, Guid, CancellationToken, Task<PublishReceipt>> readReceipt,
    Func<ValueTask> close,
    TimeProvider time,
    ILogger logger) : IAmqpSdkPublisher
{
    internal AmqpSdkPublisher(SpoolAmqpPublisher publisher, SpoolClient control, TimeProvider time, ILogger logger)
        : this(async (message, id, ct) => AmqpSdkCapability.Instance(
                await publisher.PublishAsync(message, id, ct).ConfigureAwait(false)),
            (instance, id, ct) => control.ForAmqpInstance(instance).ReadAmqpReceiptAsync(id, ct),
            publisher.DisposeAsync, time, logger) { }

    private static readonly TimeSpan PublishBudget = TimeSpan.FromSeconds(20);

    public async Task<PublishReceipt> PublishAsync(PublishMessage message, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(message.Headers);
        var snapshot = new PublishMessage
        {
            Target = message.Target,
            Subject = message.Subject,
            ContentType = message.ContentType,
            Payload = message.Payload.ToArray(),
            Headers = Array.AsReadOnly(message.Headers.ToArray()),
            CorrelationId = message.CorrelationId,
            DeduplicationKey = message.DeduplicationKey,
            TimeToLive = message.TimeToLive
        };
        bool uncertain = false;
        using var budget = new CancellationTokenSource(PublishBudget, time);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, budget.Token);
        var token = linked.Token;
        try
        {
            for (int attempt = 1; ; attempt++)
            {
                var receiptId = Guid.NewGuid();
                Guid instance;
                try
                {
                    instance = await submit(snapshot, receiptId, token).ConfigureAwait(false);
                }
                catch (SpoolAmqpPublishCanceledException)
                {
                    uncertain = true;
                    throw;
                }
                catch (SpoolAmqpException error)
                {
                    uncertain |= error.Outcome == SpoolFailureOutcome.Unknown;
                    if (snapshot.DeduplicationKey is not null && attempt < RetryPolicy.MaxAttempts
                        && (error.Outcome == SpoolFailureOutcome.Unknown
                            || error.Outcome == SpoolFailureOutcome.Rejected
                            && error.Condition == "amqp:resource-limit-exceeded"))
                    {
                        logger.LogWarning("Retrying deduplicated AMQP publish. Outcome {Outcome}, broker condition {Condition}.",
                            error.Outcome, AmqpDiagnostics.Condition(error.Condition));
                        await Task.Delay(RetryPolicy.Delay(attempt), time, token).ConfigureAwait(false);
                        continue;
                    }
                    throw PublishFailure(error, uncertain);
                }
                catch (SpoolException) when (uncertain)
                {
                    throw Unknown();
                }

                // Wire acceptance is already confirmed. Only the read can be retried now.
                try
                {
                    return await readReceipt(instance, receiptId, token).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    uncertain = true;
                    throw;
                }
                catch (Exception error) when (error is SpoolException or OperationCanceledException)
                {
                    logger.LogWarning("The broker accepted an AMQP publish but its receipt could not be read. Failure {FailureType}.",
                        error.GetType().Name);
                    throw new SpoolPublishReceiptUnavailableException();
                }
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw new SpoolOperationCanceledException(
                uncertain ? SpoolFailureOutcome.Unknown : SpoolFailureOutcome.NotSubmitted, cancellationToken);
        }
        catch (OperationCanceledException)
        {
            throw new SpoolTransportException(timedOut: true,
                uncertain ? SpoolFailureOutcome.Unknown : SpoolFailureOutcome.NotSubmitted);
        }
    }

    private static SpoolException PublishFailure(SpoolAmqpException error, bool uncertain) =>
        uncertain ? Unknown() : (error.PublishErrorCode, error.Condition) switch
        {
            ("deduplication_conflict", _) => new SpoolDeduplicationConflictException(),
            ("no_matching_subscriptions", _) => new SpoolApiException(HttpStatusCode.Conflict,
                "no_matching_subscriptions", SpoolFailureOutcome.Rejected),
            (_, "amqp:unauthorized-access") => new SpoolForbiddenException { Outcome = error.Outcome },
            (_, "amqp:resource-limit-exceeded") => new SpoolRateLimitedException("amqp_resource_limit", null)
                { Outcome = error.Outcome },
            _ => new SpoolProtocolException(
                $"{error.Message} Condition: {AmqpDiagnostics.Condition(error.Condition)}.", error.Outcome)
        };

    private static SpoolProtocolException Unknown() => new(
        "The broker outcome of an AMQP publish could not be confirmed.", SpoolFailureOutcome.Unknown);

    public ValueTask DisposeAsync() => close();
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
