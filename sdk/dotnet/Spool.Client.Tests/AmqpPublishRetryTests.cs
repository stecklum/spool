using Microsoft.Extensions.Logging.Abstractions;
using Spool.Client.Amqp;
using static Spool.Client.Tests.TestSupport;

namespace Spool.Client.Tests;

public sealed class AmqpPublishRetryTests
{
    [Theory]
    [InlineData(true, 2)]
    [InlineData(false, 1)]
    public async Task Unknown_publish_retries_only_with_same_deduplicated_snapshot(bool keyed, int expectedSends)
    {
        var original = new byte[] { 42 };
        var headers = new List<MessageHeader> { new("x-test", "before") };
        var sends = new List<Guid>();
        var receipt = new PublishReceipt(PublishOutcome.Existing, "1", DateTimeOffset.UtcNow, 2);
        Guid readId = Guid.Empty;
        await using var publisher = Adapter((message, id, _) =>
        {
            sends.Add(id);
            Assert.Equal(keyed ? "retry-key" : null, message.DeduplicationKey);
            Assert.Equal(42, message.Payload.Span[0]);
            Assert.Equal("before", Assert.Single(message.Headers).Value);
            if (sends.Count == 1)
            {
                original[0] = 0;
                headers[0] = new("x-test", "after");
                throw new AmqpTransferException("Lost acceptance.", SpoolFailureOutcome.Unknown);
            }
            return Task.FromResult(Guid.NewGuid());
        }, (_, id, _) =>
        {
            readId = id;
            return Task.FromResult(receipt);
        });
        var publication = new PublishMessage
        {
            Target = PublishTarget.Topic("events"),
            Subject = "job.test",
            ContentType = "application/octet-stream",
            Payload = original,
            Headers = headers,
            DeduplicationKey = keyed ? "retry-key" : null
        };
        if (keyed)
        {
            Assert.Equal(receipt, await publisher.PublishAsync(publication, default));
            Assert.Equal(sends[1], readId);
            Assert.NotEqual(sends[0], sends[1]);
        }
        else
        {
            var error = await Assert.ThrowsAsync<SpoolProtocolException>(() => publisher.PublishAsync(publication, default));
            Assert.Equal(SpoolFailureOutcome.Unknown, error.Outcome);
            Assert.Equal(Guid.Empty, readId);
        }
        Assert.Equal(expectedSends, sends.Count);
    }

    [Theory]
    [InlineData(false, SpoolFailureOutcome.Rejected, 1)]
    [InlineData(true, SpoolFailureOutcome.Unknown, 2)]
    public async Task A_rejected_retry_does_not_resolve_an_earlier_ambiguous_transfer(
        bool priorUnknown, SpoolFailureOutcome expected, int expectedSends)
    {
        var time = new TestClock();
        int sends = 0;
        await using var publisher = Adapter((_, _, _) =>
        {
            if (++sends == 1 && priorUnknown)
                throw new AmqpTransferException("Lost acceptance.", SpoolFailureOutcome.Unknown);
            throw new AmqpTransferException("Rejected.", SpoolFailureOutcome.Rejected, "amqp:unauthorized-access");
        }, (_, _, _) => throw new InvalidOperationException(), time: time);

        var publish = publisher.PublishAsync(Publication("retry-key"), default);
        if (priorUnknown)
        {
            await time.WaitForTimerAsync(delay => delay.TotalMilliseconds is >= 250 and <= 300);
            time.Advance(1);
        }

        var error = await Assert.ThrowsAnyAsync<SpoolException>(() => Await(publish));
        Assert.Equal(expected, error.Outcome);
        Assert.Equal(expectedSends, sends);
        if (priorUnknown)
            Assert.IsType<SpoolProtocolException>(error);
        else
            Assert.IsType<SpoolForbiddenException>(error);
    }

    [Fact]
    public async Task Accepted_publish_never_replays_when_the_receipt_read_fails()
    {
        var sendIds = new List<Guid>();
        var receipt = new PublishReceipt(PublishOutcome.Created, "1", DateTimeOffset.UtcNow, 2);
        var originalInstance = Guid.NewGuid();
        var currentInstance = Guid.NewGuid();
        await using var publisher = Adapter((_, id, _) =>
        {
            sendIds.Add(id);
            return Task.FromResult(originalInstance);
        }, (instance, id, _) =>
        {
            Assert.Equal(Assert.Single(sendIds), id);
            return instance == currentInstance ? Task.FromResult(receipt)
                : throw new SpoolTransportException(timedOut: true, SpoolFailureOutcome.ReadFailed);
        }, () => currentInstance);
        var error = await Assert.ThrowsAsync<SpoolPublishReceiptUnavailableException>(() =>
            publisher.PublishAsync(Publication(), default));
        Assert.Equal(SpoolFailureOutcome.Accepted, error.Outcome);
        Assert.Equal(Assert.Single(sendIds), error.ReceiptId);
        Assert.Equal(receipt, await publisher.RecoverReceiptAsync(error.ReceiptId, default));
        Assert.Single(sendIds);
    }

    [Fact]
    public async Task Cancellation_after_acceptance_preserves_the_receipt_id()
    {
        using var cancel = new CancellationTokenSource();
        Guid acceptedReceipt = Guid.Empty;
        await using var publisher = Adapter((_, id, _) =>
        {
            acceptedReceipt = id;
            return Task.FromResult(Guid.NewGuid());
        }, (_, _, token) =>
        {
            cancel.Cancel();
            return Task.FromCanceled<PublishReceipt>(token);
        });
        var error = await Assert.ThrowsAsync<SpoolOperationCanceledException>(() =>
            publisher.PublishAsync(Publication(), cancel.Token));
        Assert.Equal(SpoolFailureOutcome.Accepted, error.Outcome);
        Assert.NotEqual(Guid.Empty, acceptedReceipt);
        Assert.Equal(acceptedReceipt, error.ReceiptId);
    }

    [Theory]
    [InlineData(false, SpoolFailureOutcome.NotSubmitted)]
    [InlineData(true, SpoolFailureOutcome.Unknown)]
    public async Task Cancellation_retains_submission_certainty(bool submitted, SpoolFailureOutcome outcome)
    {
        using var cancel = new CancellationTokenSource();
        int sends = 0;
        await using var publisher = Adapter((_, _, token) =>
        {
            sends++;
            cancel.Cancel();
            return submitted ? Task.FromException<Guid>(new AmqpTransferCanceledException(token)) : Task.FromCanceled<Guid>(token);
        }, (_, _, _) => throw new InvalidOperationException());
        var error = await Assert.ThrowsAsync<SpoolOperationCanceledException>(() =>
            publisher.PublishAsync(Publication("retry-key"), cancel.Token));
        Assert.Equal(outcome, error.Outcome);
        Assert.Null(error.ReceiptId);
        Assert.Equal(1, sends);
    }

    private static AmqpPublisher Adapter(Func<PublishMessage, Guid, CancellationToken, Task<Guid>> send,
        Func<Guid, Guid, CancellationToken, Task<PublishReceipt>> read, Func<Guid>? currentInstance = null,
        TimeProvider? time = null) =>
        new(send, read, _ => Task.FromResult(currentInstance?.Invoke() ?? throw new InvalidOperationException()),
            () => ValueTask.CompletedTask, time ?? TimeProvider.System, NullLogger.Instance);
}
