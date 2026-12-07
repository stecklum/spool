using System.Net;

namespace Spool.Client;

public enum SpoolFailureOutcome
{
    NotSubmitted,
    Rejected,
    Unknown,
    ReadFailed,
    /// <summary>The broker accepted the publish before an error prevented reading its receipt.</summary>
    Accepted
}

public abstract class SpoolException : Exception
{
    private protected SpoolException(string message, SpoolFailureOutcome outcome) : base(message) =>
        Outcome = outcome;

    public SpoolFailureOutcome Outcome { get; internal set; }
}

public class SpoolApiException : SpoolException
{
    internal SpoolApiException(HttpStatusCode status, string code, SpoolFailureOutcome outcome)
        : base($"Broker returned HTTP {(int)status} ({code}).", outcome)
    {
        StatusCode = status;
        ErrorCode = code;
    }

    public HttpStatusCode StatusCode { get; }
    public string ErrorCode { get; }
}

public sealed class SpoolAuthenticationException : SpoolApiException
{
    internal SpoolAuthenticationException() : base(HttpStatusCode.Unauthorized, "unauthorized", SpoolFailureOutcome.Rejected) { }
}

public sealed class SpoolForbiddenException : SpoolApiException
{
    internal SpoolForbiddenException() : base(HttpStatusCode.Forbidden, "forbidden", SpoolFailureOutcome.Rejected) { }
}

public sealed class SpoolLeaseLostException : SpoolApiException
{
    internal SpoolLeaseLostException() : base(HttpStatusCode.Conflict, "lease_lost", SpoolFailureOutcome.Rejected) { }
}

public sealed class SpoolDeduplicationConflictException : SpoolApiException
{
    internal SpoolDeduplicationConflictException() : base(HttpStatusCode.Conflict, "deduplication_conflict", SpoolFailureOutcome.Rejected) { }
}

public sealed class SpoolRateLimitedException : SpoolApiException
{
    internal SpoolRateLimitedException(string code, TimeSpan? retryAfter)
        : base(HttpStatusCode.TooManyRequests, code, SpoolFailureOutcome.Rejected) => RetryAfter = retryAfter;

    public TimeSpan? RetryAfter { get; }
}

public sealed class SpoolTransportException : SpoolException
{
    internal SpoolTransportException(bool timedOut, SpoolFailureOutcome outcome, HttpRequestError? transportError = null,
        HttpStatusCode? responseStatus = null)
        : base(timedOut ? "The broker operation exceeded its time budget." : "The broker exchange was interrupted.", outcome) =>
        (TimedOut, TransportError, ResponseStatus) = (timedOut, transportError, responseStatus);

    public bool TimedOut { get; }
    internal HttpRequestError? TransportError { get; }
    internal HttpStatusCode? ResponseStatus { get; }
}

public sealed class SpoolProtocolException : SpoolException
{
    internal SpoolProtocolException(string message, SpoolFailureOutcome outcome, HttpStatusCode? status = null)
        : base(message, outcome) => StatusCode = status;

    public HttpStatusCode? StatusCode { get; }
}

public sealed class SpoolCredentialException : SpoolException
{
    internal SpoolCredentialException(string message) : base(message, SpoolFailureOutcome.NotSubmitted) { }
}

public sealed class SpoolLeaseExpiredException : SpoolException
{
    internal SpoolLeaseExpiredException() : base("The local lease deadline has elapsed.", SpoolFailureOutcome.NotSubmitted) { }
}

/// <summary>Caller cancellation. An already submitted mutation may have succeeded.</summary>
public sealed class SpoolOperationCanceledException : OperationCanceledException
{
    internal SpoolOperationCanceledException(SpoolFailureOutcome outcome, CancellationToken token, Guid? receiptId = null)
        : base("The caller canceled the broker operation.", token) => (Outcome, ReceiptId) = (outcome, receiptId);

    public SpoolFailureOutcome Outcome { get; }

    /// <summary>The receipt ID when cancellation occurred after broker acceptance.</summary>
    public Guid? ReceiptId { get; }
}

/// <summary>The broker accepted the AMQP publication, but its persisted receipt could not be read.</summary>
public sealed class SpoolPublishReceiptUnavailableException : SpoolException
{
    internal SpoolPublishReceiptUnavailableException(Guid receiptId)
        : base("The broker accepted the AMQP publication, but its receipt could not be read.",
            SpoolFailureOutcome.Accepted) => ReceiptId = receiptId;

    /// <summary>Pass this ID to MessagePublisher.RecoverPublishReceiptAsync.</summary>
    public Guid ReceiptId { get; }
}
