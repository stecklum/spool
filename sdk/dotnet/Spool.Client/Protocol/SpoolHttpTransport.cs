using System.Net;
using System.Net.Http.Headers;
using System.Runtime.ExceptionServices;
using System.Text.Json;

namespace Spool.Client.Protocol;

internal sealed class SpoolHttpTransport(
    Uri address, IHttpClientFactory clients, ICredentialProvider credentials, TimeProvider timeProvider,
    Guid? amqpInstance = null)
{
    internal static readonly TimeSpan StandardBudget = TimeSpan.FromSeconds(15);

    internal SpoolHttpTransport ForAmqpInstance(Guid instance) => new(address, clients, credentials, timeProvider, instance);

    internal async Task<TResult> ExecuteAsync<TResult>(
        HttpMethod method, string path, byte[]? body, BrokerOperation operation, TimeSpan budget,
        Func<HttpStatusCode, ReadOnlyMemory<byte>, TResult> parse, CancellationToken caller, bool longPoll = false)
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
                using var client = clients.CreateClient(longPoll ? HttpResources.PollClient : HttpResources.BrokerClient);
                using var request = new HttpRequestMessage(method, new Uri(address, path));
                request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", credential);
                if (amqpInstance is { } instance)
                    request.Headers.Add("Spool-Amqp-Instance", instance.ToString("D"));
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
                    throw BrokerErrorResponse.Translate(response, data, Outcome(), timeProvider);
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
                    HttpRequestException requestError => new SpoolTransportException(deadline.IsCancellationRequested,
                        Outcome(), requestError.HttpRequestError, status),
                    HttpIOException streamError => new SpoolTransportException(deadline.IsCancellationRequested,
                        Outcome(), streamError.HttpRequestError, status),
                    _ => new SpoolTransportException(deadline.IsCancellationRequested, Outcome(), responseStatus: status)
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
}
