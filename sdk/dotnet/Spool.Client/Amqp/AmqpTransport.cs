using System.Net;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Spool.Client.Protocol;
using global::Amqp;
using global::Amqp.Framing;
using global::Amqp.Types;

namespace Spool.Client.Amqp;

internal sealed class AmqpTransport(Func<ConnectionFactory> factory)
{
    internal AmqpTransport() : this(static () => new ConnectionFactory()) { }

    internal AmqpPublisher CreatePublisher(SpoolTransportSettings settings, ICredentialProvider credential,
        IServiceProvider services)
    {
        var control = settings.HttpClient(services, credential);
        return new AmqpPublisher(
            new AmqpSender(settings.Address, credential, factory(), settings.Namespace,
                (reply, ct) => AmqpCapability.VerifyAsync(reply, control, ct)),
            control, services.GetRequiredService<TimeProvider>(),
            services.GetService<ILogger<AmqpPublisher>>() ?? NullLogger<AmqpPublisher>.Instance);
    }

    internal Task RunConsumerAsync<T>(SpoolTransportSettings settings, ICredentialProvider credential, DeliveryTarget target,
        ConsumerOptions options, IServiceProvider services, Func<MessageContext<T>, CancellationToken, Task> handler,
        CancellationToken stoppingToken) =>
        new AmqpConsumer(new AmqpConnection(settings.Address, credential, factory()), settings,
            settings.HttpClient(services, credential), target, options, services.GetRequiredService<TimeProvider>(),
            services.GetService<ILogger<AmqpConsumer>>() ?? NullLogger<AmqpConsumer>.Instance)
        .RunAsync(handler, stoppingToken);
}

internal static class AmqpCapability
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

internal sealed class AmqpPublisher(
    Func<PublishMessage, Guid, CancellationToken, Task<Guid>> submit,
    Func<Guid, Guid, CancellationToken, Task<PublishReceipt>> readReceipt,
    Func<CancellationToken, Task<Guid>> resolveInstance,
    Func<ValueTask> close,
    TimeProvider time,
    ILogger logger) : IAsyncDisposable
{
    internal AmqpPublisher(AmqpSender publisher, SpoolClient control, TimeProvider time, ILogger logger)
        : this(async (message, id, ct) => AmqpCapability.Instance(
                await publisher.PublishAsync(message, id, ct).ConfigureAwait(false)),
            (instance, id, ct) => control.ForAmqpInstance(instance).ReadAmqpReceiptAsync(id, ct),
            control.GetAmqpInstanceAsync, publisher.DisposeAsync, time, logger) { }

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
            TimeToLive = message.TimeToLive,
            ScheduledAt = message.ScheduledAt
        };
        using var budget = new CancellationTokenSource(PublishBudget, time);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, budget.Token);
        var token = linked.Token;
        var accepted = await SubmitAsync(snapshot, cancellationToken, token).ConfigureAwait(false);
        return await ReadAcceptedReceiptAsync(accepted, cancellationToken, token).ConfigureAwait(false);
    }

    private async Task<AcceptedPublish> SubmitAsync(PublishMessage message, CancellationToken caller,
        CancellationToken token)
    {
        var outcome = SpoolFailureOutcome.NotSubmitted;
        try
        {
            for (int attempt = 1; ; attempt++)
            {
                var receiptId = Guid.NewGuid();
                try
                {
                    var instance = await submit(message, receiptId, token).ConfigureAwait(false);
                    return new AcceptedPublish(instance, receiptId);
                }
                catch (AmqpTransferCanceledException)
                {
                    outcome = SpoolFailureOutcome.Unknown;
                    throw;
                }
                catch (AmqpTransferException error)
                {
                    outcome = RetryPolicy.OutcomeAfterFailedAttempt(outcome, error.Outcome);
                    if (message.DeduplicationKey is null || attempt >= RetryPolicy.MaxAttempts
                        || !CanRetryTransfer(error))
                        throw PublishFailure(error, outcome);

                    logger.LogWarning("Retrying deduplicated AMQP publish. Outcome {Outcome}, broker condition {Condition}.",
                        error.Outcome, AmqpDiagnostics.Condition(error.Condition));
                    await Task.Delay(RetryPolicy.Delay(attempt), time, token).ConfigureAwait(false);
                }
                catch (SpoolException) when (outcome == SpoolFailureOutcome.Unknown)
                {
                    throw Unknown();
                }
            }
        }
        catch (OperationCanceledException)
        {
            // Cancellation before acceptance is ambiguous only if a transfer remains unconfirmed.
            var interrupted = outcome == SpoolFailureOutcome.Unknown ? outcome : SpoolFailureOutcome.NotSubmitted;
            if (caller.IsCancellationRequested)
                throw new SpoolOperationCanceledException(interrupted, caller);
            throw new SpoolTransportException(timedOut: true, interrupted);
        }
    }

    private async Task<PublishReceipt> ReadAcceptedReceiptAsync(AcceptedPublish accepted,
        CancellationToken caller, CancellationToken token)
    {
        try
        {
            return await readReceipt(accepted.Instance, accepted.ReceiptId, token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (caller.IsCancellationRequested)
        {
            throw new SpoolOperationCanceledException(SpoolFailureOutcome.Accepted, caller, accepted.ReceiptId);
        }
        catch (Exception error) when (error is SpoolException or OperationCanceledException)
        {
            logger.LogWarning("The broker accepted an AMQP publish but its receipt could not be read. Failure {FailureType}.",
                error.GetType().Name);
            throw new SpoolPublishReceiptUnavailableException(accepted.ReceiptId);
        }
    }

    private readonly record struct AcceptedPublish(Guid Instance, Guid ReceiptId);

    private static bool CanRetryTransfer(AmqpTransferException error) =>
        error.Outcome == SpoolFailureOutcome.Unknown
        || error.Outcome == SpoolFailureOutcome.Rejected && error.Condition == "amqp:resource-limit-exceeded";

    internal async Task<PublishReceipt> RecoverReceiptAsync(Guid receiptId, CancellationToken token)
    {
        var instance = await resolveInstance(token).ConfigureAwait(false);
        return await readReceipt(instance, receiptId, token).ConfigureAwait(false);
    }

    private static SpoolException PublishFailure(AmqpTransferException error, SpoolFailureOutcome outcome) =>
        outcome == SpoolFailureOutcome.Unknown ? Unknown() : (error.PublishErrorCode, error.Condition) switch
        {
            ("deduplication_conflict", _) => new SpoolDeduplicationConflictException(),
            ("invalid_schedule", _) => new SpoolApiException(HttpStatusCode.BadRequest,
                "invalid_schedule", SpoolFailureOutcome.Rejected),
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
