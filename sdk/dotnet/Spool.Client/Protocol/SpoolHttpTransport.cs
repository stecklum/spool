using System.Net;
using System.Net.Http.Headers;
using System.Runtime.ExceptionServices;
using System.Text.Json;

namespace Spool.Client.Protocol;

internal sealed class SpoolHttpTransport(
    Uri address, IHttpClientFactory clients, ICredentialProvider credentials, TimeProvider timeProvider)
{
    internal static readonly TimeSpan StandardBudget = TimeSpan.FromSeconds(15);

    internal async Task<TResult> ExecuteAsync<TResult>(
        HttpMethod method, string path, byte[]? body, BrokerOperation operation, TimeSpan budget,
        Func<HttpStatusCode, ReadOnlyMemory<byte>, TResult> parse, CancellationToken caller)
    {
        var started = timeProvider.GetTimestamp();
        using var deadline = new CancellationTokenSource(budget, timeProvider);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(caller, deadline.Token);
        var token = linked.Token;

        bool earlierUnknown = false;
        int attempt = 0;
        while (true)
        {
            attempt++;
            bool submitted = false;
            HttpStatusCode? status = null;
            SpoolException failure;
            try
            {
                token.ThrowIfCancellationRequested();
                var credential = await ReadCredentialAsync(token).ConfigureAwait(false);
                using var client = clients.CreateClient(HttpResources.BrokerClient);
                using var request = new HttpRequestMessage(method, new Uri(address, path));
                request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", credential);
                if (body is not null)
                {
                    request.Content = new ByteArrayContent(body);
                    request.Content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
                }

                token.ThrowIfCancellationRequested();
                submitted = true;
                using var response = await client.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, token)
                    .ConfigureAwait(false);
                status = response.StatusCode;
                int limit = response.IsSuccessStatusCode ? HttpJson.MaxSuccessBytes : HttpJson.MaxErrorBytes;
                var data = await HttpJson.ReadAsync(response.Content, limit, token).ConfigureAwait(false);

                if (!response.IsSuccessStatusCode)
                    throw ApiError(response, data, Outcome());
                if (status != HttpStatusCode.NoContent && !HttpJson.IsJson(response.Content))
                    throw new JsonException();
                var result = parse(response.StatusCode, data);
                token.ThrowIfCancellationRequested();
                return result;
            }
            catch (OperationCanceledException) when (caller.IsCancellationRequested)
            {
                throw new SpoolOperationCanceledException(Outcome(), caller);
            }
            catch (Exception ex) when (ex is HttpRequestException or IOException or OperationCanceledException
                or JsonException or ArgumentException or BodyTooLargeException or SpoolException)
            {
                failure = ex switch
                {
                    SpoolException known => known,
                    JsonException or ArgumentException => new SpoolProtocolException("The broker returned an invalid response.", Outcome(), status),
                    BodyTooLargeException => new SpoolProtocolException("The broker response exceeds its size limit.", Outcome(), status),
                    _ => new SpoolTransportException(deadline.IsCancellationRequested, Outcome())
                };
            }

            if (earlierUnknown)
                failure.Outcome = SpoolFailureOutcome.Unknown;

            bool retryRateLimit = failure is SpoolRateLimitedException && operation != BrokerOperation.Consumer;
            bool retryInterruption = operation is BrokerOperation.Read or BrokerOperation.DeduplicatedPublish
                && RetryPolicy.IsTemporary(failure);
            if (attempt >= RetryPolicy.MaxAttempts || !(retryRateLimit || retryInterruption))
                ExceptionDispatchInfo.Throw(failure);

            var delay = RetryPolicy.Delay(attempt, (failure as SpoolRateLimitedException)?.RetryAfter);
            if (delay >= budget - timeProvider.GetElapsedTime(started))
                ExceptionDispatchInfo.Throw(failure);

            earlierUnknown |= failure.Outcome == SpoolFailureOutcome.Unknown;
            try
            {
                await Task.Delay(delay, timeProvider, token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (caller.IsCancellationRequested)
            {
                throw new SpoolOperationCanceledException(earlierUnknown ? SpoolFailureOutcome.Unknown : failure.Outcome, caller);
            }
            catch (OperationCanceledException)
            {
                throw new SpoolTransportException(true, failure.Outcome);
            }

            SpoolFailureOutcome Outcome() => earlierUnknown || (submitted && operation != BrokerOperation.Read)
                ? SpoolFailureOutcome.Unknown
                : submitted ? SpoolFailureOutcome.ReadFailed : SpoolFailureOutcome.NotSubmitted;
        }
    }

    private async ValueTask<string> ReadCredentialAsync(CancellationToken token)
    {
        try
        {
            var pending = credentials.GetTokenAsync(token);
            var value = pending.IsCompletedSuccessfully
                ? pending.Result
                : await pending.AsTask().WaitAsync(token).ConfigureAwait(false);
            return BrokerValue.IsBearer(value) ? value : throw new SpoolCredentialException("The credential provider returned an invalid bearer token.");
        }
        catch (Exception ex) when (ex is not (OperationCanceledException or SpoolCredentialException))
        {
            throw new SpoolCredentialException("The credential provider could not supply a bearer token.");
        }
    }

    private SpoolException ApiError(HttpResponseMessage response, ReadOnlyMemory<byte> body, SpoolFailureOutcome outcome)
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
                new SpoolRateLimitedException(code, GetRetryAfter(response)),
            (HttpStatusCode.BadRequest, "invalid_request" or "invalid_payload_encoding" or "invalid_lease_token")
            or (HttpStatusCode.UnsupportedMediaType, "unsupported_media_type")
            or (HttpStatusCode.RequestTimeout, "request_body_timeout")
            or (HttpStatusCode.RequestEntityTooLarge, "payload_too_large")
            or (HttpStatusCode.NotFound, "namespace_not_found" or "target_not_found" or "topic_not_found" or "api_key_not_found")
            or (HttpStatusCode.Conflict, "namespace_already_exists" or "resource_already_exists" or "no_matching_subscriptions")
            or (HttpStatusCode.ServiceUnavailable, "broker_shutting_down" or "identity_provider_unavailable") =>
                new SpoolApiException(status, code, SpoolFailureOutcome.Rejected),
            (HttpStatusCode.ServiceUnavailable, "broker_unavailable") or (HttpStatusCode.InternalServerError, "internal_error") =>
                new SpoolApiException(status, code, outcome),
            _ => new SpoolApiException(status, "unknown_error", outcome)
        };
    }

    private TimeSpan? GetRetryAfter(HttpResponseMessage response)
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
}
