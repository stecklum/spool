using System.Collections.Concurrent;
using System.Diagnostics;

using Spool.Client;

internal sealed class SdkBenchmark(BenchmarkOptions options, ISpoolClient producer, ISpoolClient consumer)
{
    private const int MaxCorrelationEntries = 8192;
    private readonly ConcurrentDictionary<string, long> _correlations = new();
    private readonly byte[] _payload = new byte[options.PayloadBytes];
    private readonly PublishTarget _publishTarget = PublishTarget.Queue(options.Queue);
    private readonly DeliveryTarget _deliveryTarget = DeliveryTarget.Queue(options.Queue);
    private readonly string _runId = Guid.NewGuid().ToString("N");
    private long _sequence;
    private int _publishersRemaining = options.Producers;

    internal async Task<object> RunAsync()
    {
        await WarmupAsync();
        using var abort = new CancellationTokenSource();
        using var correlationSlots = new SemaphoreSlim(MaxCorrelationEntries);
        var begin = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
        var publishing = Enumerable.Range(0, options.Producers)
            .Select(_ => ProduceAsync(begin.Task, correlationSlots, abort.Token)).ToArray();
        var consuming = Enumerable.Range(0, options.Consumers)
            .Select(_ => ConsumeAsync(begin.Task, correlationSlots, abort.Token)).ToArray();
        var all = Task.WhenAll(publishing.Concat(consuming));
        var duration = TimeSpan.FromSeconds(options.DurationSeconds);
        Console.WriteLine("SPOOL_PHASE measurement");
        long started = Stopwatch.GetTimestamp();
        begin.SetResult(started);
        var measurementRemaining = duration - Stopwatch.GetElapsedTime(started);
        if (measurementRemaining > TimeSpan.Zero)
            await Task.Delay(measurementRemaining);
        Console.WriteLine("SPOOL_PHASE drain");
        abort.CancelAfter(TimeSpan.FromSeconds(options.DrainSeconds));

        var results = await all;
        double totalSeconds = Stopwatch.GetElapsedTime(started).TotalSeconds;
        Console.WriteLine("SPOOL_PHASE done");
        var publish = new OperationSamples();
        var receive = new OperationSamples();
        var empty = new OperationSamples();
        var complete = new OperationSamples();
        var lifecycle = new OperationSamples();
        var settlementBatchSizes = new int[17];
        foreach (var result in results)
        {
            publish.Merge(result.Publish);
            receive.Merge(result.Receive);
            empty.Merge(result.EmptyReceive);
            complete.Merge(result.Complete);
            lifecycle.Merge(result.Lifecycle);
            for (int size = 1; size < settlementBatchSizes.Length; size++)
                settlementBatchSizes[size] += result.SettlementBatchSizes[size];
        }

        int retriedDeliveries = results.Sum(result => result.Retried);
        int uncorrelated = results.Sum(result => result.Uncorrelated);
        if (uncorrelated != 0)
            throw new InvalidOperationException("The benchmark queue contains an uncorrelated delivery. Use an isolated queue.");

        return new
        {
            chapter = 57,
            scenario = "sdk-end-to-end",
            configuration = new { options.Producers, options.Consumers, options.BatchSize, options.PayloadBytes,
                options.DurationSeconds, options.DrainSeconds, options.SettlementMode, warmupOperations = 1, maxCorrelationEntries = MaxCorrelationEntries },
            result = new
            {
                measurementMs = duration.TotalMilliseconds,
                drainMs = Math.Max(0, totalSeconds - duration.TotalSeconds) * 1000,
                abortRequested = abort.IsCancellationRequested,
                outstandingCorrelations = _correlations.Count,
                droppedCorrelations = results.Sum(result => result.CorrelationCapacity),
                retriedDeliveries,
                completeRequests = settlementBatchSizes.Sum(),
                completedDeliveries = complete.Deliveries,
                leaseLost = results.Sum(result => result.LeaseLost),
                settlementRateLimits = results.Sum(result => result.SettlementRateLimits),
                settlementBatchSize = Enumerable.Range(1, 16).Where(size => settlementBatchSizes[size] != 0)
                    .ToDictionary(size => size, size => settlementBatchSizes[size]),
                publish = publish.Summary(duration),
                receive = receive.Summary(duration),
                emptyReceive = empty.Summary(duration),
                complete = complete.Summary(duration),
                lifecycle = lifecycle.Summary(duration),
                lifecycleIncludingDrainLatencyUs = lifecycle.CombinedLatency()
            }
        };
    }

    private PublishMessage Message(string correlation) => new()
    {
        Target = _publishTarget, Subject = "work.started", ContentType = "application/octet-stream",
        Payload = _payload, CorrelationId = correlation
    };

    private async Task WarmupAsync()
    {
        var correlation = $"{_runId}-warmup";
        var receipt = await producer.PublishAsync(Message(correlation));
        var warmup = await consumer.ReceiveAsync(_deliveryTarget, new ReceiveOptions { Limit = 2 });
        if (receipt.Outcome != PublishOutcome.Created || warmup.Count != 1
            || warmup[0].Message.CorrelationId != correlation || warmup[0].Message.MessageId != receipt.MessageId)
            throw new InvalidOperationException("The benchmark requires an empty queue during warm-up.");
        await consumer.CompleteAsync(warmup[0].Lease);
    }

    private async Task<TaskSamples> ProduceAsync(Task<long> begin, SemaphoreSlim slots, CancellationToken abort)
    {
        long started = await begin;
        var output = new TaskSamples();
        try
        {
            while (InMeasurement(started, Stopwatch.GetTimestamp()) && !abort.IsCancellationRequested)
            {
                if (!slots.Wait(0))
                {
                    output.CorrelationCapacity++;
                    await Task.Delay(10, abort);
                    continue;
                }
                string correlation = $"{_runId}-{Interlocked.Increment(ref _sequence)}";
                var message = Message(correlation);
                long before = Stopwatch.GetTimestamp();
                if (!_correlations.TryAdd(correlation, before))
                    throw new InvalidOperationException("Duplicate benchmark correlation.");

                try
                {
                    var receipt = await producer.PublishAsync(message, abort);
                    if (receipt is not { Outcome: PublishOutcome.Created, DeliveryCount: 1 })
                        throw new InvalidOperationException("An SDK queue publish must create one delivery.");
                    Record(output.Publish, started, before, Stopwatch.GetTimestamp(), 1);
                }
                catch (SpoolException error)
                {
                    output.Publish.Error(error);
                    if (error.Outcome is SpoolFailureOutcome.Rejected or SpoolFailureOutcome.NotSubmitted)
                        Forget(correlation, slots);
                    await PauseAsync(error, abort);
                }
                catch (SpoolOperationCanceledException error) when (abort.IsCancellationRequested)
                {
                    output.Publish.Error("canceled");
                    if (error.Outcome is SpoolFailureOutcome.Rejected or SpoolFailureOutcome.NotSubmitted)
                        Forget(correlation, slots);
                }
            }
        }
        catch (OperationCanceledException) when (abort.IsCancellationRequested) { }
        finally { Interlocked.Decrement(ref _publishersRemaining); }
        return output;
    }

    private async Task<TaskSamples> ConsumeAsync(Task<long> begin, SemaphoreSlim slots, CancellationToken abort)
    {
        var output = new TaskSamples();
        long started = await begin;
        var receiveOptions = new ReceiveOptions { Limit = options.BatchSize, Wait = TimeSpan.FromSeconds(1) };
        try
        {
            while (!abort.IsCancellationRequested
                && (Volatile.Read(ref _publishersRemaining) != 0 || !_correlations.IsEmpty))
            {
                IReadOnlyList<LeasedMessage> batch;
                long before = Stopwatch.GetTimestamp();
                try { batch = await consumer.ReceiveAsync(_deliveryTarget, receiveOptions, abort); }
                catch (SpoolException error)
                {
                    output.Receive.Error(error);
                    await PauseAsync(error, abort);
                    continue;
                }
                Record(batch.Count > 0 ? output.Receive : output.EmptyReceive, started, before, Stopwatch.GetTimestamp(), batch.Count);

                output.Retried += batch.Count(delivery => delivery.AttemptCount != 1);
                if (options.SettlementMode == "batch")
                {
                    if (batch.Count != 0)
                        await SettleAsync(output, started, batch, slots, abort);
                }
                else
                {
                    foreach (var delivery in batch)
                        await SettleAsync(output, started, [delivery], slots, abort);
                }
            }
        }
        catch (OperationCanceledException) when (abort.IsCancellationRequested) { }
        return output;
    }

    private async Task SettleAsync(TaskSamples output, long started, IReadOnlyList<LeasedMessage> deliveries,
        SemaphoreSlim slots, CancellationToken abort)
    {
        foreach (var delivery in deliveries)
        {
            if (delivery.Message.CorrelationId is not { } correlation || !_correlations.ContainsKey(correlation))
                output.Uncorrelated++;
        }
        var leases = deliveries.Select(delivery => delivery.Lease).ToArray();
        var earliestExpiry = leases.Min(lease => lease.ExpiresAt);

        for (int attempt = 1; !abort.IsCancellationRequested; attempt++)
        {
            long before = Stopwatch.GetTimestamp();
            IReadOnlyList<CompleteResult> results;
            try
            {
                if (options.SettlementMode == "batch")
                    results = await consumer.CompleteBatchAsync(leases, abort);
                else
                {
                    await consumer.CompleteAsync(leases[0], abort);
                    results = [new(leases[0].DeliveryId, CompleteStatus.Completed)];
                }
            }
            catch (SpoolRateLimitedException error)
            {
                output.SettlementBatchSizes[leases.Length]++;
                output.SettlementRateLimits++;
                output.Complete.Error(error);
                var delay = RateLimitDelay(error);
                if (attempt >= 3 || DateTimeOffset.UtcNow + delay + TimeSpan.FromSeconds(1) >= earliestExpiry)
                    return;
                await Task.Delay(delay, abort);
                continue;
            }
            catch (SpoolException error)
            {
                if (error.Outcome != SpoolFailureOutcome.NotSubmitted)
                    output.SettlementBatchSizes[leases.Length]++;
                if (error is SpoolLeaseLostException)
                    output.LeaseLost++;
                output.Complete.Error(error);
                if (error is SpoolAuthenticationException or SpoolForbiddenException)
                    throw;
                return;
            }
            catch (SpoolOperationCanceledException error)
            {
                if (error.Outcome != SpoolFailureOutcome.NotSubmitted)
                    output.SettlementBatchSizes[leases.Length]++;
                throw;
            }

            output.SettlementBatchSizes[leases.Length]++;
            long finished = Stopwatch.GetTimestamp();
            int completed = 0;
            for (int index = 0; index < results.Count; index++)
            {
                if (results[index].Status == CompleteStatus.LeaseLost)
                {
                    output.LeaseLost++;
                    continue;
                }
                completed++;
                if (deliveries[index].Message.CorrelationId is { } correlation
                    && _correlations.TryRemove(correlation, out long sent))
                {
                    slots.Release();
                    Record(output.Lifecycle, started, sent, finished, 1);
                }
            }
            Record(output.Complete, started, before, finished, completed);
            return;
        }
    }

    private void Forget(string correlation, SemaphoreSlim slots)
    {
        if (_correlations.TryRemove(correlation, out _))
            slots.Release();
    }

    private static TimeSpan RateLimitDelay(SpoolRateLimitedException error) =>
        error.RetryAfter is { } retryAfter && retryAfter > TimeSpan.FromSeconds(1) ? retryAfter : TimeSpan.FromSeconds(1);

    private static async Task PauseAsync(SpoolException error, CancellationToken abort)
    {
        if (error is SpoolAuthenticationException or SpoolForbiddenException)
            throw error;
        var delay = error is SpoolRateLimitedException limited ? RateLimitDelay(limited) : TimeSpan.FromMilliseconds(250);
        await Task.Delay(delay, abort);
    }

    private bool InMeasurement(long start, long timestamp) =>
        Stopwatch.GetElapsedTime(start, timestamp).TotalSeconds < options.DurationSeconds;

    private void Record(OperationSamples metric, long start, long before, long finished, int deliveries) =>
        metric.Record(Stopwatch.GetElapsedTime(before, finished), InMeasurement(start, finished), deliveries);
}

internal sealed class TaskSamples
{
    internal OperationSamples Publish { get; } = new();
    internal OperationSamples Receive { get; } = new();
    internal OperationSamples EmptyReceive { get; } = new();
    internal OperationSamples Complete { get; } = new();
    internal OperationSamples Lifecycle { get; } = new();
    internal int CorrelationCapacity { get; set; }
    internal int Retried { get; set; }
    internal int Uncorrelated { get; set; }
    internal int LeaseLost { get; set; }
    internal int SettlementRateLimits { get; set; }
    internal int[] SettlementBatchSizes { get; } = new int[17];
}

internal sealed class OperationSamples
{
    private readonly List<double> _measurement = [];
    private readonly List<double> _drain = [];
    private readonly Dictionary<string, int> _errors = new(StringComparer.Ordinal);
    private int _measurementDeliveries;
    private int _drainDeliveries;

    internal int Deliveries => _measurementDeliveries + _drainDeliveries;

    internal object? CombinedLatency() => Latencies([.. _measurement, .. _drain]);

    internal void Record(TimeSpan duration, bool inMeasurement, int deliveries)
    {
        if (inMeasurement)
        {
            _measurement.Add(duration.TotalMicroseconds);
            _measurementDeliveries += deliveries;
        }
        else
        {
            _drain.Add(duration.TotalMicroseconds);
            _drainDeliveries += deliveries;
        }
    }

    internal void Error(SpoolException error) => Error(error is SpoolApiException api ? api.ErrorCode : error.GetType().Name);

    internal void Error(string category) => _errors[category] = _errors.GetValueOrDefault(category) + 1;

    internal void Merge(OperationSamples other)
    {
        _measurement.AddRange(other._measurement);
        _drain.AddRange(other._drain);
        _measurementDeliveries += other._measurementDeliveries;
        _drainDeliveries += other._drainDeliveries;
        foreach (var (category, count) in other._errors)
            _errors[category] = _errors.GetValueOrDefault(category) + count;
    }

    internal object Summary(TimeSpan window) => new
    {
        measured = _measurement.Count,
        measuredPerSecond = _measurement.Count / window.TotalSeconds,
        measuredDeliveries = _measurementDeliveries,
        measuredDeliveriesPerSecond = _measurementDeliveries / window.TotalSeconds,
        drain = _drain.Count,
        drainDeliveries = _drainDeliveries,
        latencyUs = Latencies(_measurement),
        drainLatencyUs = Latencies(_drain),
        errors = _errors
    };

    private static object? Latencies(List<double> samples)
    {
        if (samples.Count == 0)
            return null;
        samples.Sort();
        double At(int p) => samples[(p * samples.Count + 99) / 100 - 1];
        return new { samples = samples.Count, min = samples[0], mean = samples.Average(),
            p50 = At(50), p95 = At(95), p99 = At(99), max = samples[^1] };
    }
}
