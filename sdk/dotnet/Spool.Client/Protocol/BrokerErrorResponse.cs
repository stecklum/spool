using System.Net;
using System.Text.Json;

namespace Spool.Client.Protocol;

internal static class BrokerErrorResponse
{
    internal static SpoolException Translate(HttpResponseMessage response, ReadOnlyMemory<byte> body,
        SpoolFailureOutcome outcome, TimeProvider timeProvider)
    {
        var status = response.StatusCode;
        if ((int)status < 400)
            return new SpoolProtocolException("The broker returned an unexpected HTTP status.", outcome, status);
        if (!HttpJson.IsJson(response.Content))
            return new SpoolApiException(status, "unknown_error", outcome);

        string code;
        try
        {
            code = HttpJson.Decode<ErrorDto>(body).Code;
        }
        catch (JsonException)
        {
            return new SpoolApiException(status, "unknown_error", outcome);
        }

        return (status, code) switch
        {
            (HttpStatusCode.Unauthorized, "unauthorized") => new SpoolAuthenticationException(),
            (HttpStatusCode.Forbidden, "forbidden") => new SpoolForbiddenException(),
            (HttpStatusCode.Conflict, "lease_lost") => new SpoolLeaseLostException(),
            (HttpStatusCode.Conflict, "deduplication_conflict") => new SpoolDeduplicationConflictException(),
            (HttpStatusCode.TooManyRequests, "rate_limited" or "request_capacity_exhausted"
                or "consumer_capacity_exhausted" or "authentication_capacity_exhausted") =>
                new SpoolRateLimitedException(code, GetRetryAfter(response, timeProvider)),
            (HttpStatusCode.BadRequest, "invalid_request" or "invalid_payload_encoding" or "invalid_lease_token" or "invalid_schedule")
            or (HttpStatusCode.UnsupportedMediaType, "unsupported_media_type")
            or (HttpStatusCode.RequestTimeout, "request_body_timeout")
            or (HttpStatusCode.RequestEntityTooLarge, "payload_too_large")
            or (HttpStatusCode.NotFound, "namespace_not_found" or "target_not_found" or "topic_not_found" or "api_key_not_found")
            or (HttpStatusCode.Conflict, "namespace_already_exists" or "resource_already_exists"
                or "no_matching_subscriptions" or "amqp_instance_mismatch")
            or (HttpStatusCode.ServiceUnavailable, "access_changed" or "broker_shutting_down" or "identity_provider_unavailable") =>
                new SpoolApiException(status, code, SpoolFailureOutcome.Rejected),
            (HttpStatusCode.ServiceUnavailable, "broker_unavailable") or (HttpStatusCode.InternalServerError, "internal_error") =>
                new SpoolApiException(status, code, outcome),
            _ => new SpoolApiException(status, "unknown_error", outcome)
        };
    }

    private static TimeSpan? GetRetryAfter(HttpResponseMessage response, TimeProvider timeProvider)
    {
        var value = response.Headers.RetryAfter;
        if (value?.Delta is { } delta)
            return delta;
        if (value?.Date is { } date)
        {
            var difference = date - timeProvider.GetUtcNow();
            return difference > TimeSpan.Zero ? difference : TimeSpan.Zero;
        }
        return null;
    }

    private sealed class ErrorDto
    {
        public required string Code { get; init; }
        public required string Message { get; init; }
    }
}
