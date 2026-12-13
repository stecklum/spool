using Microsoft.Extensions.Logging;
using Spool.Client.Protocol;

namespace Spool.Client;

internal sealed class LeaseCoordinator(ILeaseSettlement client, ConsumerOptions options, TimeProvider time, ILogger logger)
{
    private static readonly TimeSpan MinRenewDelay = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan MaxRenewDelay = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan OperationBudget = TimeSpan.FromSeconds(5);

    internal async Task<bool> ProcessAsync(LeasedMessage delivery, Func<CancellationToken, Task> handler, CancellationToken abort)
    {
        var lease = delivery.Lease;
        if (UsableTime(lease) <= TimeSpan.Zero || abort.IsCancellationRequested)
            return false;

        using var maxProcessing = new CancellationTokenSource(options.MaxProcessingDuration, time);
        using var processing = CancellationTokenSource.CreateLinkedTokenSource(abort, maxProcessing.Token);
        var token = processing.Token;
        Task work = InvokeAsync(handler, token);
        try
        {
            bool renewable = options.LeaseRenewalInterval > TimeSpan.Zero;
            while (!work.IsCompleted)
            {
                var remaining = UsableTime(lease);
                if (remaining <= TimeSpan.Zero)
                    return false;

                var renewIn = Min(Min(MaxRenewDelay, options.LeaseRenewalInterval), remaining / 2);
                bool shouldRenew = renewable && renewIn >= MinRenewDelay;
                if (await HandlerFinishedAsync(work, shouldRenew ? renewIn : remaining, token).ConfigureAwait(false))
                    break;
                if (!shouldRenew || UsableTime(lease) <= TimeSpan.Zero)
                    return false;

                // A running renew is always observed before settlement, even when the handler has already finished.
                var renewed = await WithinLeaseAsync(ct => client.RenewAsync(lease, ct), lease, token).ConfigureAwait(false);
                renewable = renewed.ExpiresAt > lease.ExpiresAt;
                lease = renewed;
            }

            bool succeeded = await ObserveHandlerAsync(work).ConfigureAwait(false);
            token.ThrowIfCancellationRequested();
            await WithinLeaseAsync(async ct =>
            {
                if (succeeded)
                    await client.CompleteAsync(lease, ct).ConfigureAwait(false);
                else
                    await client.AbandonAsync(lease, ct).ConfigureAwait(false);
                return true;
            }, lease, token).ConfigureAwait(false);
            return true;
        }
        catch (SpoolException error) when (error is not (SpoolAuthenticationException or SpoolForbiddenException))
        {
            logger.LogWarning("Delivery left to broker recovery after {FailureType}. Broker status {Status}.",
                error.GetType().Name, (error as SpoolApiException)?.StatusCode);
            return false;
        }
        catch (OperationCanceledException)
        {
            logger.LogDebug("Delivery stopped at its processing or lease deadline.");
            return false;
        }
        finally
        {
            if (!work.IsCompleted)
            {
                try
                {
                    await processing.CancelAsync().ConfigureAwait(false);
                }
                catch (AggregateException)
                {
                    logger.LogWarning("A message handler cancellation callback failed.");
                }
            }
            // A canceled handler remains owned by this delivery until it exits.
            await work.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }
    }

    private async Task<T> WithinLeaseAsync<T>(Func<CancellationToken, Task<T>> operation, LeaseHandle lease, CancellationToken abort)
    {
        var total = Min(UsableTime(lease), OperationBudget);
        if (total <= TimeSpan.Zero)
            throw new SpoolLeaseExpiredException();

        var started = time.GetTimestamp();
        using var deadline = new CancellationTokenSource(total, time);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(abort, deadline.Token);
        for (int attempt = 1; ; attempt++)
        {
            linked.Token.ThrowIfCancellationRequested();
            if (UsableTime(lease) <= TimeSpan.Zero)
                throw new SpoolLeaseExpiredException();
            try
            {
                var result = await operation(linked.Token).ConfigureAwait(false);
                linked.Token.ThrowIfCancellationRequested();
                return result;
            }
            catch (SpoolApiException error) when (attempt < RetryPolicy.MaxAttempts
                && (error is SpoolRateLimitedException || error.ErrorCode == "access_changed"))
            {
                var delay = RetryPolicy.Delay(attempt, (error as SpoolRateLimitedException)?.RetryAfter);
                if (delay >= Min(UsableTime(lease), total - time.GetElapsedTime(started)))
                    throw;
                await Task.Delay(delay, time, linked.Token).ConfigureAwait(false);
            }
        }
    }

    private async Task<bool> HandlerFinishedAsync(Task handler, TimeSpan delay, CancellationToken abort)
    {
        using var wake = CancellationTokenSource.CreateLinkedTokenSource(abort);
        Task timer = Task.Delay(delay, time, wake.Token);
        if (await Task.WhenAny(handler, timer).ConfigureAwait(false) == handler)
        {
            wake.Cancel();
            await timer.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            return true;
        }
        await timer.ConfigureAwait(false);
        return false;
    }

    private async Task<bool> ObserveHandlerAsync(Task handler)
    {
        try
        {
            await handler.ConfigureAwait(false);
            return true;
        }
        catch (Exception)
        {
            logger.LogWarning("The message handler failed.");
            return false;
        }
    }

    private static async Task InvokeAsync(Func<CancellationToken, Task> handler, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        await handler(token).ConfigureAwait(false);
    }

    private static TimeSpan Min(TimeSpan left, TimeSpan right) => left < right ? left : right;

    private TimeSpan UsableTime(LeaseHandle lease) => lease.Remaining - options.SettlementBuffer;
}
