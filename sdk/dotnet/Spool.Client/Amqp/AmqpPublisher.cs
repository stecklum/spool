using System.Net;
using Microsoft.Extensions.Logging;
using Spool.Client.Protocol;

namespace Spool.Client.Amqp;

internal sealed class AmqpPublisher(
    Func<PublishMessage, Guid, CancellationToken, Task<Guid>> submit,
    Func<Guid, Guid, CancellationToken, Task<PublishReceipt>> readReceipt,
    Func<CancellationToken, Task<Guid>> resolveInstance,
    Func<ValueTask> close,
    TimeProvider time,
    ILogger logger) : IAsyncDisposable
{
    internal AmqpPublisher(AmqpSender publisher, IAmqpControl control, TimeProvider time, ILogger logger)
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
            OrderingKey = message.OrderingKey,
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
