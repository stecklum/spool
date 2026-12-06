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
                throw new SpoolAmqpException("Lost acceptance.", SpoolFailureOutcome.Unknown);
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

    [Fact]
    public async Task Accepted_publish_never_replays_when_the_receipt_read_fails()
    {
        int sends = 0;
        await using var publisher = Adapter((_, _, _) =>
        {
            sends++;
            return Task.FromResult(Guid.NewGuid());
        }, (_, _, _) => throw new SpoolTransportException(timedOut: true, SpoolFailureOutcome.ReadFailed));
        await Assert.ThrowsAsync<SpoolPublishReceiptUnavailableException>(() =>
            publisher.PublishAsync(Publication("retry-key"), default));
        Assert.Equal(1, sends);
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
            return submitted ? Task.FromException<Guid>(new SpoolAmqpPublishCanceledException(token)) : Task.FromCanceled<Guid>(token);
        }, (_, _, _) => throw new InvalidOperationException());
        var error = await Assert.ThrowsAsync<SpoolOperationCanceledException>(() =>
            publisher.PublishAsync(Publication("retry-key"), cancel.Token));
        Assert.Equal(outcome, error.Outcome);
        Assert.Equal(1, sends);
    }

    private static AmqpSdkPublisher Adapter(Func<PublishMessage, Guid, CancellationToken, Task<Guid>> send,
        Func<Guid, Guid, CancellationToken, Task<PublishReceipt>> read) =>
        new(send, read, () => ValueTask.CompletedTask, TimeProvider.System, NullLogger.Instance);
}
