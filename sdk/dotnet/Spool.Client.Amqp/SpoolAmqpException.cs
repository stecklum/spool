using global::Amqp;

namespace Spool.Client.Amqp;

public sealed class SpoolAmqpException : Exception
{
    internal SpoolAmqpException(string message, SpoolFailureOutcome outcome, string? condition = null, string? description = null)
        : base(message)
    {
        Outcome = outcome;
        Condition = condition;
        PublishErrorCode = (condition, description) switch
        {
            ("amqp:precondition-failed", "deduplication conflict") => "deduplication_conflict",
            ("amqp:not-found", "no matching subscription") => "no_matching_subscriptions",
            _ => null
        };
    }

    public SpoolFailureOutcome Outcome { get; }
    public string? Condition { get; }
    internal string? PublishErrorCode { get; }

    internal static string? ErrorCondition(AmqpException error) => error.Error?.Condition?.ToString();
}

public sealed class SpoolAmqpPublishCanceledException : OperationCanceledException
{
    internal SpoolAmqpPublishCanceledException(CancellationToken token)
        : base("AMQP publish was cancelled after submission. The broker outcome is unknown.", token) { }

    public SpoolFailureOutcome Outcome => SpoolFailureOutcome.Unknown;
}
