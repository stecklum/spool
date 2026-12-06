using global::Amqp;

namespace Spool.Client.Amqp;

public sealed class SpoolAmqpException : Exception
{
    internal SpoolAmqpException(string message, SpoolFailureOutcome outcome, string? condition = null)
        : base(message)
    {
        Outcome = outcome;
        Condition = condition;
    }

    public SpoolFailureOutcome Outcome { get; }
    public string? Condition { get; }

    internal static string? ErrorCondition(AmqpException error) => error.Error?.Condition?.ToString();
}

public sealed class SpoolAmqpPublishCanceledException : OperationCanceledException
{
    internal SpoolAmqpPublishCanceledException(CancellationToken token)
        : base("AMQP publish was cancelled after submission. The broker outcome is unknown.", token) { }

    public SpoolFailureOutcome Outcome => SpoolFailureOutcome.Unknown;
}
