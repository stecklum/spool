using System.Collections.Concurrent;
using System.Net;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using static Spool.Client.Tests.TestSupport;

namespace Spool.Client.Tests;

public sealed class ConsumerTests
{
    [Fact]
    public async Task Dead_letter_waits_for_renewal_and_confirmation_and_settles_only_once()
    {
        var time = new TestClock();
        var renewing = Signal();
        var renewed = Signal();
        var requested = Signal();
        var submitting = Signal();
        var commit = Signal();
        var confirmed = Signal();
        var latest = Lease(time, 40);
        int calls = 0;
        var client = new ConsumerClient
        {
            Renew = async (_, ct) =>
            {
                renewing.SetResult();
                await renewed.Task.WaitAsync(ct);
                return latest;
            },
            DeadLetter = (lease, ct) =>
            {
                Assert.Same(latest, lease);
                Interlocked.Increment(ref calls);
                submitting.TrySetResult();
                return commit.Task.WaitAsync(ct);
            }
        };
        var coordinator = new LeaseCoordinator(client, new ConsumerOptions(), time, NullLogger.Instance);
        var process = coordinator.ProcessAsync<Job>(Delivery(time), async (context, ct) =>
        {
            await renewing.Task.WaitAsync(ct);
            var first = context.DeadLetterAsync(ct);
            var second = context.DeadLetterAsync(ct);
            requested.SetResult();
            await Task.WhenAll(first, second);
            await context.DeadLetterAsync(ct);
            confirmed.SetResult();
            throw new InvalidOperationException("The handler failed after the broker committed.");
        }, default);
        await time.WaitForTimerAsync(delay => delay == TimeSpan.FromSeconds(10));
        time.Advance(10);
        await Await(requested.Task);
        Assert.Equal(0, calls);
        renewed.SetResult();
        await Await(submitting.Task);
        Assert.False(confirmed.Task.IsCompleted);
        commit.SetResult();
        Assert.True(await Await(process));
        Assert.True(confirmed.Task.IsCompletedSuccessfully);
        Assert.Equal(1, calls);
    }

    [Fact]
    public async Task Unconfirmed_dead_letter_never_falls_back_to_complete_or_abandon()
    {
        var time = new TestClock();
        int calls = 0;
        var client = new ConsumerClient
        {
            DeadLetter = (_, _) =>
            {
                calls++;
                throw new SpoolTransportException(false, SpoolFailureOutcome.Unknown);
            }
        };
        var coordinator = new LeaseCoordinator(client, new ConsumerOptions(), time, NullLogger.Instance);
        var failures = new List<SpoolFailureOutcome>();
        var confirmed = await Await(coordinator.ProcessAsync<Job>(Delivery(time), async (context, ct) =>
        {
            for (int i = 0; i < 2; i++)
            {
                try { await context.DeadLetterAsync(ct); }
                catch (SpoolTransportException error) { failures.Add(error.Outcome); }
            }
        }, default));
        Assert.False(confirmed);
        Assert.Equal([SpoolFailureOutcome.Unknown, SpoolFailureOutcome.Unknown], failures);
        Assert.Equal(1, calls);
    }

    [Fact]
    public async Task Canceling_a_submitted_dead_letter_preserves_the_unknown_outcome()
    {
        var time = new TestClock();
        using var cancel = new CancellationTokenSource();
        int calls = 0;
        var factory = new Factory((_, request, token) =>
        {
            Assert.EndsWith("/dead-letter", request.RequestUri!.AbsolutePath);
            calls++;
            cancel.Cancel();
            return Task.FromCanceled<HttpResponseMessage>(token);
        });
        var client = new SpoolClient(Address, "demo", new ApiKeyCredentialProvider(ApiKey), factory, time);
        var coordinator = new LeaseCoordinator(client, new ConsumerOptions(), time, NullLogger.Instance);
        SpoolFailureOutcome? observed = null;
        var confirmed = await Await(coordinator.ProcessAsync<Job>(Delivery(time), async (context, _) =>
        {
            try { await context.DeadLetterAsync(cancel.Token); }
            catch (SpoolOperationCanceledException error) { observed = error.Outcome; }
        }, default));
        Assert.False(confirmed);
        Assert.Equal(SpoolFailureOutcome.Unknown, observed);
        Assert.Equal(1, calls);
    }

    [Fact]
    public async Task Lost_renewal_unblocks_a_pending_dead_letter_without_submitting_it()
    {
        var time = new TestClock();
        var renewing = Signal();
        var requested = Signal();
        var canceled = Signal();
        var client = new ConsumerClient
        {
            Renew = async (_, ct) =>
            {
                renewing.SetResult();
                await requested.Task.WaitAsync(ct);
                throw new SpoolLeaseLostException();
            }
        };
        var coordinator = new LeaseCoordinator(client, new ConsumerOptions(), time, NullLogger.Instance);
        var process = coordinator.ProcessAsync<Job>(Delivery(time), async (context, ct) =>
        {
            await renewing.Task.WaitAsync(ct);
            var rejection = context.DeadLetterAsync(ct);
            requested.SetResult();
            try { await rejection; }
            catch (OperationCanceledException) { canceled.SetResult(); }
        }, default);
        await time.WaitForTimerAsync(delay => delay == TimeSpan.FromSeconds(10));
        time.Advance(10);
        Assert.False(await Await(process));
        Assert.True(canceled.Task.IsCompletedSuccessfully);
    }

    [Fact]
    public async Task Dead_letter_cannot_start_after_automatic_settlement()
    {
        var time = new TestClock();
        MessageContext<Job>? saved = null;
        var client = new ConsumerClient { Complete = (_, _) => Task.CompletedTask };
        var coordinator = new LeaseCoordinator(client, new ConsumerOptions(), time, NullLogger.Instance);
        Assert.True(await coordinator.ProcessAsync<Job>(Delivery(time), (context, _) =>
        {
            saved = context;
            return Task.CompletedTask;
        }, default));
        await Assert.ThrowsAsync<InvalidOperationException>(() => saved!.DeadLetterAsync());
    }

    [Fact]
    public async Task Consumer_retries_after_policy_replacement()
    {
        var time = new TestClock();
        using var stopping = new CancellationTokenSource();
        int receives = 0, completions = 0, handled = 0;
        var changed = new SpoolApiException(HttpStatusCode.ServiceUnavailable, "access_changed", SpoolFailureOutcome.Rejected);
        var client = new ConsumerClient
        {
            Receive = (_, _, _) => ++receives == 1
                ? Task.FromException<IReadOnlyList<LeasedMessage>>(changed)
                : Task.FromResult<IReadOnlyList<LeasedMessage>>([Delivery(time)]),
            Complete = (_, _) =>
            {
                if (++completions == 1)
                    return Task.FromException(changed);
                stopping.Cancel();
                return Task.CompletedTask;
            }
        };
        var consumer = new MessageConsumer(client, Queue, timeProvider: time);
        var running = consumer.RunAsync<ReadOnlyMemory<byte>>((_, _) => Mark(ref handled), stopping.Token);
        for (int attempt = 0; attempt < 2; attempt++)
        {
            await time.WaitForTimerAsync(delay => delay >= TimeSpan.FromMilliseconds(250)
                && delay <= TimeSpan.FromMilliseconds(300));
            time.Advance(0.301);
        }
        await Await(running);
        Assert.Equal(2, receives);
        Assert.Equal(2, completions);
        Assert.Equal(1, handled);
    }

    [Fact]
    public async Task Consumer_respects_retry_after_and_operation_deadlines()
    {
        var time = new TestClock();
        int renewals = 0, completions = 0;
        var work = Signal();
        var client = new ConsumerClient
        {
            Renew = (lease, _) => Interlocked.Increment(ref renewals) == 1
                ? Task.FromException<LeaseHandle>(new SpoolRateLimitedException("rate_limited", TimeSpan.FromSeconds(2)))
                : Task.FromResult(Lease(time)),
            Complete = (_, _) => Mark(ref completions)
        };
        var process = Coordinate(client, time, Delivery(time), ct => work.Task.WaitAsync(ct));
        await time.WaitForTimerAsync(delay => delay == TimeSpan.FromSeconds(10));
        time.Advance(10);
        await time.WaitForTimerAsync(delay => delay == TimeSpan.FromSeconds(2));
        work.SetResult();
        time.Advance(1);
        Assert.Equal(1, renewals);
        Assert.Equal(0, completions);
        time.Advance(1);
        await Await(process);
        Assert.Equal(2, renewals);
        Assert.Equal(1, completions);

        foreach (bool duringRenewal in new[] { true, false })
        {
            time = new TestClock();
            int requests = 0;
            var canceled = Signal();
            var refusal = new SpoolRateLimitedException("rate_limited", TimeSpan.FromSeconds(4));
            client = new ConsumerClient
            {
                Renew = (_, _) => { requests++; return Task.FromException<LeaseHandle>(refusal); },
                Complete = (_, _) => { requests++; return Task.FromException(refusal); }
            };
            process = Coordinate(client, time, Delivery(time, seconds: 7),
                duringRenewal ? WaitForCancellation(canceled) : _ => Task.CompletedTask);
            if (duringRenewal)
            {
                await time.WaitForTimerAsync(delay => delay == TimeSpan.FromSeconds(3));
                time.Advance(3);
            }
            else
            {
                // Settlement with a long Retry-After is allowed only inside the single operation budget.
                await time.WaitForTimerAsync(delay => delay == TimeSpan.FromSeconds(4));
                time.Advance(4);
            }
            await Await(process);
            Assert.Equal(duringRenewal ? 1 : 2, requests);
            if (duringRenewal)
                Assert.True(canceled.Task.IsCompletedSuccessfully);
        }

        time = new TestClock();
        int settlementAttempts = 0;
        client = new ConsumerClient
        {
            Complete = (_, _) =>
            {
                settlementAttempts++;
                return Task.FromException(new SpoolRateLimitedException("rate_limited", TimeSpan.FromSeconds(2)));
            }
        };
        await Await(Coordinate(client, time, Delivery(time, seconds: 3), _ => Task.CompletedTask));
        Assert.Equal(1, settlementAttempts);

        time = new TestClock();
        using var stopping = new CancellationTokenSource();
        int receives = 0;
        client = new ConsumerClient
        {
            Receive = (_, _, _) =>
            {
                receives++;
                if (receives == 1)
                    return Task.FromException<IReadOnlyList<LeasedMessage>>(
                        new SpoolRateLimitedException("consumer_capacity_exhausted", TimeSpan.FromSeconds(3)));
                stopping.Cancel();
                return Task.FromResult<IReadOnlyList<LeasedMessage>>([]);
            }
        };
        var consumer = new MessageConsumer(client, Queue, timeProvider: time);
        var run = consumer.RunAsync<ReadOnlyMemory<byte>>((_, _) => Task.CompletedTask, stopping.Token);
        await time.WaitForTimerAsync(delay => delay == TimeSpan.FromSeconds(3));
        time.Advance(2);
        Assert.Equal(1, receives);
        time.Advance(1);
        await Await(run);
        Assert.Equal(2, receives);
    }

    [Fact]
    public async Task Lease_coordinator_renews_until_handler_completes()
    {
        var time = new TestClock();
        int renewals = 0, completions = 0, executions = 0;
        var client = new ConsumerClient
        {
            Renew = (_, _) =>
            {
                Assert.Equal(0, completions);
                renewals++;
                return Task.FromResult(Lease(time));
            },
            Complete = (lease, _) =>
            {
                Assert.True(lease.ExpiresAt > time.GetUtcNow());
                return Mark(ref completions);
            }
        };
        var process = Coordinate(client, time, Delivery(time), ct =>
        {
            executions++;
            return Task.Delay(TimeSpan.FromSeconds(70), time, ct);
        });
        for (int i = 0; i < 7; i++)
        {
            await time.WaitForTimerAsync(delay => delay == TimeSpan.FromSeconds(10));
            time.Advance(10);
        }
        await Await(process);
        Assert.Equal(1, executions);
        Assert.Equal(1, completions);
        int count = renewals;
        Assert.InRange(count, 6, 7);
        time.Advance(60);
        Assert.Equal(count, renewals);

        time = new TestClock();
        var entered = Signal();
        var exited = Signal();
        var allowRenew = Signal();
        var finishHandler = Signal();
        var confirmed = Lease(time, 40);
        completions = 0;
        client = new ConsumerClient
        {
            Renew = async (_, token) =>
            {
                entered.SetResult();
                await allowRenew.Task.WaitAsync(token);
                exited.SetResult();
                return confirmed;
            },
            Complete = (lease, _) =>
            {
                Assert.True(exited.Task.IsCompletedSuccessfully);
                Assert.Same(confirmed, lease);
                return Mark(ref completions);
            }
        };
        process = Coordinate(client, time, Delivery(time), ct => finishHandler.Task.WaitAsync(ct));
        await time.WaitForTimerAsync(delay => delay == TimeSpan.FromSeconds(10));
        time.Advance(10);
        await Await(entered.Task);
        finishHandler.SetResult();
        Assert.Equal(0, completions);
        allowRenew.SetResult();
        await Await(process);
        Assert.Equal(1, completions);
    }

    [Fact]
    public async Task Lease_coordinator_stops_when_ownership_is_uncertain()
    {
        var time = new TestClock();
        int renewals = 0;
        var canceled = Signal();
        var client = new ConsumerClient
        {
            Renew = (lease, _) => { renewals++; return Task.FromResult(lease); }
        };
        var task = Coordinate(client, time, Delivery(time, seconds: 2), WaitForCancellation(canceled));
        await time.WaitForTimerAsync(delay => delay == TimeSpan.FromSeconds(1));
        time.Advance(1);
        await Await(task);
        Assert.True(canceled.Task.IsCompletedSuccessfully);
        Assert.Equal(0, renewals);

        // The consumer may first see a delivery after the original lease budget has elapsed.
        time = new TestClock();
        var delayedDelivery = Delivery(time);
        time.Advance(35);
        time.Adjust(Now.AddSeconds(20));
        bool handlerStarted = false;
        await Await(Coordinate(new ConsumerClient(), time, delayedDelivery, _ =>
        {
            handlerStarted = true;
            return Task.CompletedTask;
        }));
        Assert.False(handlerStarted);

        foreach (var outcome in new[] { "no-extension", "lease-lost", "timeout" })
        {
            time = new TestClock();
            canceled = Signal();
            renewals = 0;
            client = new ConsumerClient
            {
                Renew = async (lease, token) =>
                {
                    renewals++;
                    if (outcome == "lease-lost")
                        throw new SpoolLeaseLostException();
                    if (outcome == "timeout")
                        await Task.Delay(Timeout.InfiniteTimeSpan, token);
                    return lease;
                }
            };
            task = Coordinate(client, time, Delivery(time, seconds: 7), WaitForCancellation(canceled));
            await time.WaitForTimerAsync(delay => delay == TimeSpan.FromSeconds(3));
            time.Advance(3);
            if (outcome == "no-extension")
            {
                // The first 3-second timer belongs to the in-flight renewal budget, the second to the lease wait.
                await time.WaitForTimerAsync(delay => delay == TimeSpan.FromSeconds(3));
                await time.WaitForTimerAsync(delay => delay == TimeSpan.FromSeconds(3));
                time.Advance(3);
            }
            if (outcome == "timeout")
            {
                await time.WaitForTimerAsync(delay => delay == TimeSpan.FromSeconds(3));
                time.Advance(3);
            }
            await Await(task);
            Assert.Equal(1, renewals);
            Assert.True(canceled.Task.IsCompletedSuccessfully);
        }
    }

    [Fact]
    public async Task Consumer_processes_bounded_batches_and_drains_on_shutdown()
    {
        var time = new TestClock();
        using var stop = new CancellationTokenSource();
        var allEntered = Signal();
        var release = Signal();
        int receives = 0, entries = 0, completed = 0;
        var client = new ConsumerClient
        {
            Receive = (_, options, _) =>
            {
                Assert.Equal(4, options.Limit);
                Assert.Equal(TimeSpan.FromSeconds(10), options.Wait);
                receives++;
                return Task.FromResult<IReadOnlyList<LeasedMessage>>([.. Enumerable.Range(1, 4)
                    .Select(id => Delivery(time, id: id.ToString()))]);
            },
            Complete = (_, _) => Mark(ref completed)
        };
        var consumer = new MessageConsumer(client, Queue, timeProvider: time);
        var running = consumer.RunAsync<Job>(async (context, token) =>
        {
            Assert.Equal("finished", context.Payload.JobId);
            if (Interlocked.Increment(ref entries) == 4)
                allEntered.SetResult();
            await release.Task.WaitAsync(token);
        }, stop.Token);

        await Await(allEntered.Task);
        Assert.Equal(1, receives);
        stop.Cancel();
        Assert.False(running.IsCompleted);
        release.SetResult();
        await Await(running);
        Assert.Equal(1, receives);
        Assert.Equal(4, completed);

        using var forceStop = new CancellationTokenSource();
        var entered = Signal();
        var canceled = Signal();
        client = new ConsumerClient
        {
            Receive = (_, _, _) => Task.FromResult<IReadOnlyList<LeasedMessage>>([Delivery(time)])
        };
        consumer = new MessageConsumer(client, Queue, new ConsumerOptions { DrainTimeout = TimeSpan.FromSeconds(2) }, time);
        running = consumer.RunAsync<ReadOnlyMemory<byte>>(async (_, token) =>
        {
            entered.SetResult();
            await WaitForCancellation(canceled)(token);
        }, forceStop.Token);
        await Await(entered.Task);
        forceStop.Cancel();
        time.Advance(2);
        await Await(running);
        Assert.True(canceled.Task.IsCompletedSuccessfully);

        var drainingReceive = new TaskCompletionSource<IReadOnlyList<LeasedMessage>>(TaskCreationOptions.RunContinuationsAsynchronously);
        var receiveEntered = Signal();
        using var stopDuringReceive = new CancellationTokenSource();
        var finalCalls = 0;
        client = new ConsumerClient
        {
            Receive = (_, _, token) =>
            {
                receiveEntered.SetResult();
                return drainingReceive.Task.WaitAsync(token);
            },
            Abandon = (_, _) => Mark(ref finalCalls)
        };
        consumer = new MessageConsumer(client, Queue, timeProvider: time);
        running = consumer.RunAsync<Job>((_, _) => throw new InvalidOperationException("Deserialization should fail first."),
            stopDuringReceive.Token);
        await Await(receiveEntered.Task);
        stopDuringReceive.Cancel();
        drainingReceive.SetResult([Delivery(time, json: "{bad JSON")]);
        await Await(running);
        Assert.Equal(1, finalCalls);
    }

    [Fact]
    public async Task Consumer_creates_independent_scopes_per_delivery()
    {
        var time = new TestClock();
        var services = new ServiceCollection();
        var observed = new ScopeTracker();
        var nextReceive = Signal();
        var ids = new ConcurrentDictionary<string, byte>();
        var client = new ConsumerClient
        {
            Receive = async (_, _, token) =>
            {
                if (observed.Received == 0)
                {
                    observed.Received++;
                    return [.. Enumerable.Range(1, 4).Select(id => Delivery(time, id: id.ToString()))];
                }
                nextReceive.TrySetResult();
                await Task.Delay(Timeout.InfiniteTimeSpan, token);
                return [];
            },
            Complete = (lease, _) => { Assert.True(ids.TryAdd(lease.DeliveryId, 0)); return Task.CompletedTask; }
        };
        var spool = services.AddSpool(options => options.BaseAddress = Address).UseApiKey(ApiKey)
            .AddConsumer<Job, ScopedHandler>(Queue).AddConsumer<Job, ScopedHandler>(DeliveryTarget.Queue("other"));
        Assert.Throws<InvalidOperationException>(() => spool.UseCredentials(new BootstrapCredentialProvider(Bootstrap)));
        services.Replace(ServiceDescriptor.Singleton<ISpoolClient>(client));
        services.Replace(ServiceDescriptor.Singleton<TimeProvider>(time));
        services.AddSingleton(observed);
        services.AddScoped<ScopedService>();
        await using var provider = services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
        var targets = provider.GetServices<IHostedService>().Cast<BackgroundService>().ToArray();
        Assert.Equal(2, targets.Length);
        var hosted = targets[0];
        await hosted.StartAsync(CancellationToken.None);
        await Await(observed.AllEntered.Task);
        Assert.Equal(4, observed.Scopes.Distinct().Count());
        Assert.Equal(0, observed.Disposed);
        observed.Release.SetResult();
        await Await(nextReceive.Task);
        Assert.Equal(4, ids.Count);
        Assert.Equal(4, observed.Disposed);
        var stop = hosted.StopAsync(CancellationToken.None);
        time.Advance(45);
        await Await(stop);
    }

    private static Task Coordinate(ConsumerClient client, TimeProvider time, LeasedMessage delivery,
        Func<CancellationToken, Task> handler) =>
        new LeaseCoordinator(client, new ConsumerOptions(), time, NullLogger.Instance)
            .ProcessAsync<ReadOnlyMemory<byte>>(delivery, (_, ct) => handler(ct), default);

    private static Func<CancellationToken, Task> WaitForCancellation(TaskCompletionSource canceled) => async token =>
    {
        try { await Task.Delay(Timeout.InfiniteTimeSpan, token); }
        finally { if (token.IsCancellationRequested) canceled.TrySetResult(); }
    };

    private static Task Mark(ref int count)
    {
        Interlocked.Increment(ref count);
        return Task.CompletedTask;
    }

    private sealed record Job(string JobId);

    private sealed class ConsumerClient : ISpoolClient
    {
        public Func<DeliveryTarget, ReceiveOptions, CancellationToken, Task<IReadOnlyList<LeasedMessage>>>? Receive { get; init; }
        public Func<LeaseHandle, CancellationToken, Task<LeaseHandle>>? Renew { get; init; }
        public Func<LeaseHandle, CancellationToken, Task>? Complete { get; init; }
        public Func<LeaseHandle, CancellationToken, Task>? Abandon { get; init; }
        public Func<LeaseHandle, CancellationToken, Task>? DeadLetter { get; init; }

        public Task<PublishReceipt> PublishAsync(PublishMessage message, CancellationToken cancellationToken = default) =>
            throw new InvalidOperationException("Unexpected Publish");
        public Task<IReadOnlyList<LeasedMessage>> ReceiveAsync(DeliveryTarget target, ReceiveOptions options, CancellationToken cancellationToken = default) =>
            Receive?.Invoke(target, options, cancellationToken) ?? throw new InvalidOperationException("Unexpected Receive");
        public Task<LeaseHandle> RenewAsync(LeaseHandle lease, CancellationToken cancellationToken = default) =>
            Renew?.Invoke(lease, cancellationToken) ?? throw new InvalidOperationException("Unexpected Renew");
        public Task CompleteAsync(LeaseHandle lease, CancellationToken cancellationToken = default) =>
            Complete?.Invoke(lease, cancellationToken) ?? throw new InvalidOperationException("Unexpected Complete");
        public Task<IReadOnlyList<CompleteResult>> CompleteBatchAsync(IReadOnlyList<LeaseHandle> leases,
            CancellationToken cancellationToken = default) => throw new InvalidOperationException("Unexpected CompleteBatch");
        public Task AbandonAsync(LeaseHandle lease, CancellationToken cancellationToken = default) =>
            Abandon?.Invoke(lease, cancellationToken) ?? throw new InvalidOperationException("Unexpected Abandon");
        public Task DeadLetterAsync(LeaseHandle lease, CancellationToken cancellationToken = default) =>
            DeadLetter?.Invoke(lease, cancellationToken) ?? throw new InvalidOperationException("Unexpected DeadLetter");
    }

    private sealed class ScopeTracker
    {
        internal ConcurrentBag<Guid> Scopes { get; } = [];
        internal TaskCompletionSource AllEntered { get; } = Signal();
        internal TaskCompletionSource Release { get; } = Signal();
        internal int Received;
        internal int Disposed;
    }

    private sealed class ScopedService(ScopeTracker tracker) : IAsyncDisposable
    {
        internal Guid Id { get; } = Guid.NewGuid();

        public ValueTask DisposeAsync()
        {
            Interlocked.Increment(ref tracker.Disposed);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class ScopedHandler(ScopedService scoped, ScopeTracker tracker) : IMessageHandler<Job>
    {
        public async Task HandleAsync(MessageContext<Job> context, CancellationToken cancellationToken)
        {
            tracker.Scopes.Add(scoped.Id);
            if (tracker.Scopes.Count == 4)
                tracker.AllEntered.TrySetResult();
            await tracker.Release.Task.WaitAsync(cancellationToken);
        }
    }
}
