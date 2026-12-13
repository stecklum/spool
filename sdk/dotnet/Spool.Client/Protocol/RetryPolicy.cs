namespace Spool.Client.Protocol;

internal static class RetryPolicy
{
    internal const int MaxAttempts = 3;

    internal static TimeSpan Delay(int attempt, TimeSpan? retryAfter = null)
    {
        var backoff = TimeSpan.FromMilliseconds(250 * (1 << (attempt - 1)) + Random.Shared.Next(0, 51));
        return retryAfter is { } after && after > backoff ? after : backoff;
    }

    // A later failure cannot establish whether an earlier ambiguous attempt committed.
    internal static SpoolFailureOutcome OutcomeAfterFailedAttempt(
        SpoolFailureOutcome previous, SpoolFailureOutcome current) =>
        previous == SpoolFailureOutcome.Unknown ? previous : current;

    internal static bool IsTemporary(SpoolException error) =>
        error is SpoolTransportException
            or SpoolApiException
        {
            StatusCode: System.Net.HttpStatusCode.InternalServerError
                or System.Net.HttpStatusCode.BadGateway or System.Net.HttpStatusCode.ServiceUnavailable
                or System.Net.HttpStatusCode.GatewayTimeout
        };
}

internal enum BrokerOperation
{
    Read,
    DeduplicatedPublish,
    Mutation,
    Consumer
}
