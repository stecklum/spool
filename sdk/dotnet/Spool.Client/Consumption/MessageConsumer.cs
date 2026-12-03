using System.Text.Json;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Spool.Client.Protocol;

namespace Spool.Client;

public sealed class MessageConsumer
{
    private readonly ISpoolClient _client;
    private readonly DeliveryTarget _target;
    private readonly ConsumerOptions _options;
    private readonly TimeProvider _time;
    private readonly ILogger<MessageConsumer> _logger;

    public MessageConsumer(ISpoolClient client, DeliveryTarget target, ConsumerOptions? options = null,
        TimeProvider? timeProvider = null, ILogger<MessageConsumer>? logger = null)
    {
        ArgumentNullException.ThrowIfNull(client);
        ArgumentNullException.ThrowIfNull(target);
        _client = client;
        _target = target;
        _options = (options ?? new()).ValidatedCopy();
        _time = timeProvider ?? TimeProvider.System;
        _logger = logger ?? NullLogger<MessageConsumer>.Instance;
    }

    public Task RunAsync<T>(Func<MessageContext<T>, CancellationToken, Task> handler,
        CancellationToken stopAccepting = default, CancellationToken abort = default) =>
        RunAsync(handler, delivery => JsonSerializer.Deserialize<T>(delivery.Message.Payload.Span, MessageJson.Options)
            ?? throw new JsonException(), stopAccepting, abort);

    public Task RunRawAsync(Func<MessageContext<ReadOnlyMemory<byte>>, CancellationToken, Task> handler,
        CancellationToken stopAccepting = default, CancellationToken abort = default) =>
        RunAsync(handler, delivery => delivery.Message.Payload, stopAccepting, abort);

    private async Task RunAsync<T>(Func<MessageContext<T>, CancellationToken, Task> handler, Func<LeasedMessage, T> decode,
        CancellationToken stopAccepting, CancellationToken abort)
    {
        ArgumentNullException.ThrowIfNull(handler);
        using var processing = CancellationTokenSource.CreateLinkedTokenSource(abort);
        var token = processing.Token;
        await using var drain = _time.CreateTimer(_ => AbortDrain(processing), null, Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
        using var stop = stopAccepting.Register(() => drain.Change(_options.DrainTimeout, Timeout.InfiniteTimeSpan));
        using var betweenBatches = CancellationTokenSource.CreateLinkedTokenSource(stopAccepting, token);

        var coordinator = new LeaseCoordinator(_client, _options, _time, _logger);
        var receive = new ReceiveOptions { Limit = _options.MaxConcurrency, Wait = _options.LongPollWait };
        int failures = 0;
        try
        {
            while (!betweenBatches.IsCancellationRequested)
            {
                IReadOnlyList<LeasedMessage> batch;
                var started = _time.GetTimestamp();
                try
                {
                    batch = await _client.ReceiveAsync(_target, receive, token).ConfigureAwait(false);
                    if (batch.Count > receive.Limit)
                        throw new SpoolProtocolException("The broker returned too many deliveries.", SpoolFailureOutcome.Unknown);
                    failures = 0;
                }
                catch (SpoolException error) when (error is SpoolRateLimitedException or SpoolCredentialException
                    || RetryPolicy.IsTemporary(error))
                {
                    failures = Math.Min(failures + 1, 5);
                    var transport = error as SpoolTransportException;
                    var api = error as SpoolApiException;
                    _logger.LogWarning("Receive will resume after {FailureType}. Outcome {Outcome}, " +
                        "timed out {TimedOut}, transport error {TransportError}, HTTP status {StatusCode}, broker code {BrokerCode}, " +
                        "elapsed {ElapsedMs} ms.",
                        error.GetType().Name, error.Outcome, transport?.TimedOut, transport?.TransportError,
                        api?.StatusCode ?? transport?.ResponseStatus, api?.ErrorCode, (long)_time.GetElapsedTime(started).TotalMilliseconds);
                    await PauseAsync(RetryPolicy.Delay(failures, (error as SpoolRateLimitedException)?.RetryAfter),
                        betweenBatches.Token).ConfigureAwait(false);
                    continue;
                }

                if (batch.Count == 0)
                {
                    if (_time.GetElapsedTime(started) < TimeSpan.FromMilliseconds(250))
                        await PauseAsync(TimeSpan.FromMilliseconds(250), betweenBatches.Token).ConfigureAwait(false);
                    continue;
                }

                await Task.WhenAll(batch.Select(delivery => coordinator.ProcessAsync(delivery,
                    ct => handler(new MessageContext<T>(delivery.Lease.Namespace, delivery, decode(delivery)), ct), token)))
                    .ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (betweenBatches.IsCancellationRequested) { }
    }

    private async Task PauseAsync(TimeSpan delay, CancellationToken token)
    {
        var started = _time.GetTimestamp();
        // Retry-After can exceed the platform's maximum timer duration.
        for (var remaining = delay; remaining > TimeSpan.Zero; remaining = delay - _time.GetElapsedTime(started))
        {
            var slice = remaining > TimeSpan.FromHours(1) ? TimeSpan.FromHours(1) : remaining;
            await Task.Delay(slice, _time, token).ConfigureAwait(false);
        }
    }

    private void AbortDrain(CancellationTokenSource processing)
    {
        try
        {
            processing.Cancel();
        }
        catch (AggregateException)
        {
            _logger.LogWarning("A message handler cancellation callback failed during drain.");
        }
    }
}
