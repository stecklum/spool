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

        var previousOutcome = SpoolFailureOutcome.NotSubmitted;
        int attempt = 0;
        while (true)
        {
            attempt++;
            var interruptionOutcome = SpoolFailureOutcome.NotSubmitted;
            HttpStatusCode? status = null;
            SpoolException failure;
            try
            {
                token.ThrowIfCancellationRequested();
                var credential = await BearerCredentials.ReadAsync(credentials, token).ConfigureAwait(false);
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
                interruptionOutcome = operation == BrokerOperation.Read
                    ? SpoolFailureOutcome.ReadFailed
                    : SpoolFailureOutcome.Unknown;
                using var response = await client.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, token)
                    .ConfigureAwait(false);
                status = response.StatusCode;
                int limit = response.IsSuccessStatusCode ? HttpJson.MaxSuccessBytes : HttpJson.MaxErrorBytes;
                var data = await HttpJson.ReadAsync(response.Content, limit, token).ConfigureAwait(false);

                if (!response.IsSuccessStatusCode)
                    throw BrokerErrorResponse.Translate(response, data, interruptionOutcome, timeProvider);
                if (status != HttpStatusCode.NoContent && !HttpJson.IsJson(response.Content))
                    throw new JsonException();
                var result = parse(response.StatusCode, data);
                token.ThrowIfCancellationRequested();
                return result;
            }
            catch (OperationCanceledException) when (caller.IsCancellationRequested)
            {
                throw new SpoolOperationCanceledException(
                    RetryPolicy.OutcomeAfterFailedAttempt(previousOutcome, interruptionOutcome), caller);
            }
            catch (Exception ex) when (ex is HttpRequestException or IOException or OperationCanceledException
                or JsonException or ArgumentException or BodyTooLargeException or SpoolException)
            {
                failure = ex switch
                {
                    SpoolException known => known,
                    JsonException or ArgumentException => new SpoolProtocolException(
                        "The broker returned an invalid response.", interruptionOutcome, status),
                    BodyTooLargeException => new SpoolProtocolException(
                        "The broker response exceeds its size limit.", interruptionOutcome, status),
                    HttpRequestException requestError => new SpoolTransportException(deadline.IsCancellationRequested,
                        interruptionOutcome, requestError.HttpRequestError, status),
                    HttpIOException streamError => new SpoolTransportException(deadline.IsCancellationRequested,
                        interruptionOutcome, streamError.HttpRequestError, status),
                    _ => new SpoolTransportException(deadline.IsCancellationRequested, interruptionOutcome, responseStatus: status)
                };
            }

            failure.Outcome = RetryPolicy.OutcomeAfterFailedAttempt(previousOutcome, failure.Outcome);

            bool retryRateLimit = failure is SpoolRateLimitedException && operation != BrokerOperation.Consumer;
            bool retryInterruption = operation is BrokerOperation.Read or BrokerOperation.DeduplicatedPublish
                && RetryPolicy.IsTemporary(failure);
            if (attempt >= RetryPolicy.MaxAttempts || !(retryRateLimit || retryInterruption))
                ExceptionDispatchInfo.Throw(failure);

            var delay = RetryPolicy.Delay(attempt, (failure as SpoolRateLimitedException)?.RetryAfter);
            if (delay >= budget - timeProvider.GetElapsedTime(started))
                ExceptionDispatchInfo.Throw(failure);

            previousOutcome = failure.Outcome;
            try
            {
                await Task.Delay(delay, timeProvider, token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (caller.IsCancellationRequested)
            {
                throw new SpoolOperationCanceledException(previousOutcome, caller);
            }
            catch (OperationCanceledException)
            {
                throw new SpoolTransportException(true, previousOutcome);
            }
        }
    }
}
