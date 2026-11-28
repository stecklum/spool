using System.Net;
using System.Net.Http.Json;
using System.Threading.Channels;
using Microsoft.Extensions.Time.Testing;

namespace Spool.Client.Tests;

internal static class TestSupport
{
    internal const string Bootstrap = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    internal const string LeaseToken = "550e8400-e29b-41d4-a716-446655440000";
    internal const string KeyId = "a____________________A";
    internal static readonly string ApiKey = $"spool_k1.{KeyId}.{new string('A', 43)}";
    internal const string Secret = "a-confidential-value";
    internal static readonly Uri Address = new("https://broker.example.test/");
    internal static readonly DateTimeOffset Now = DateTimeOffset.Parse("2026-11-28T12:00:00Z");
    internal static readonly DeliveryTarget Queue = DeliveryTarget.Queue("jobs");
    internal static readonly byte[] Payload = [0, 1, 255, 128];

    internal static TaskCompletionSource Signal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    internal static Task Await(Task task) => task.WaitAsync(TimeSpan.FromSeconds(5));
    internal static Task<T> Await<T>(Task<T> task) => task.WaitAsync(TimeSpan.FromSeconds(5));

    internal static PublishMessage Publication(string? key = null, ReadOnlyMemory<byte>? payload = null) => new()
    {
        Target = PublishTarget.Queue("jobs"),
        Subject = "jobs.requested",
        ContentType = "application/octet-stream",
        Payload = payload ?? Payload,
        Headers = [new("source", "test")],
        CorrelationId = "request-1",
        DeduplicationKey = key,
        TimeToLive = TimeSpan.FromMinutes(5)
    };

    internal static HttpResponseMessage Json(object body, HttpStatusCode status = HttpStatusCode.OK) =>
        new(status) { Content = JsonContent.Create(body) };

    internal static HttpResponseMessage Error(HttpStatusCode status, string code) =>
        Json(new { code, message = Secret }, status);

    internal static HttpResponseMessage Receipt(bool created = true) =>
        Json(new
        {
            outcome = created ? "created" : "existing",
            messageId = "9223372036854775807",
            acceptedAtUnixMs = Now.ToUnixTimeMilliseconds(),
            deliveryCount = 2
        }, created ? HttpStatusCode.Created : HttpStatusCode.OK);

    internal static object Message(string kind = "queue", string name = "jobs") => new
    {
        messageId = "9223372036854775807",
        target = new { kind, name },
        subject = "jobs.requested",
        contentType = "application/octet-stream",
        payloadBase64 = Convert.ToBase64String(Payload),
        headers = new[] { new[] { "first", "one" }, new[] { "first", "two" } },
        correlationId = "request-1",
        deduplicationKey = "stable",
        ttlMs = 300_000,
        acceptedAtUnixMs = Now.ToUnixTimeMilliseconds()
    };

    internal static LeaseHandle Lease(TimeProvider time, int seconds = 30, string id = "101") =>
        new(Address, "demo", id, LeaseToken, time.GetUtcNow().AddSeconds(seconds), time);

    internal static LeasedMessage Delivery(TimeProvider time, int seconds = 30, string id = "101", string json = """{"jobId":"finished"}""") =>
        new(Queue, Lease(time, seconds, id), 1, new("7", PublishTarget.Queue("jobs"), "jobs.requested", "application/json",
            System.Text.Encoding.UTF8.GetBytes(json), [], null, null, null, time.GetUtcNow()));

    internal sealed class Factory(Func<string, HttpRequestMessage, CancellationToken, Task<HttpResponseMessage>> send)
        : IHttpClientFactory
    {
        public HttpClient CreateClient(string name) => new(new Handler((request, token) => send(name, request, token)))
        {
            Timeout = Timeout.InfiniteTimeSpan
        };

        internal static Factory From(Func<HttpRequestMessage, HttpResponseMessage> send) =>
            new((_, request, _) => Task.FromResult(send(request)));

        private sealed class Handler(Func<HttpRequestMessage, CancellationToken, Task<HttpResponseMessage>> handler)
            : HttpMessageHandler
        {
            protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) =>
                handler(request, cancellationToken);
        }
    }

    internal sealed class TestClock : TimeProvider
    {
        private readonly FakeTimeProvider _clock = new(Now);
        private readonly Channel<TimeSpan> _timers = Channel.CreateUnbounded<TimeSpan>();
        public override long TimestampFrequency => _clock.TimestampFrequency;
        private long _utcOffsetTicks;

        public override DateTimeOffset GetUtcNow() => _clock.GetUtcNow().AddTicks(Interlocked.Read(ref _utcOffsetTicks));
        public override long GetTimestamp() => _clock.GetTimestamp();
        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            var timer = _clock.CreateTimer(callback, state, dueTime, period);
            _timers.Writer.TryWrite(dueTime);
            return timer;
        }

        internal void Advance(double seconds) => _clock.Advance(TimeSpan.FromSeconds(seconds));
        internal void Adjust(DateTimeOffset utcNow) =>
            Interlocked.Exchange(ref _utcOffsetTicks, (utcNow - _clock.GetUtcNow()).Ticks);
        internal async Task WaitForTimerAsync(Func<TimeSpan, bool> match)
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            while (!match(await _timers.Reader.ReadAsync(timeout.Token))) { }
        }
    }
}
