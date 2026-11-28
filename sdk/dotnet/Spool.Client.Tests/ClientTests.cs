using System.Net;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Logging;
using Spool.Client.Protocol;
using static Spool.Client.Tests.TestSupport;

namespace Spool.Client.Tests;

public sealed class ClientTests
{
    [Fact]
    public async Task Client_preserves_broker_wire_contract()
    {
        var queue = Queue;
        const string ns = "/v1/namespaces";
        const string demo = ns + "/demo";
        var cursor = new PageOptions(1, "a");
        var time = new TestClock();
        var expires = time.GetUtcNow().AddSeconds(25);
        var calls = new Queue<(HttpMethod Method, string Path, Func<JsonElement, HttpResponseMessage> Respond)>();
        var factory = new Factory(async (name, request, token) =>
        {
            Assert.Equal(HttpResources.BrokerClient, name);
            var next = calls.Dequeue();
            Assert.Equal(next.Method, request.Method);
            Assert.Equal(next.Path, request.RequestUri!.PathAndQuery);
            var expectedToken = request.RequestUri.AbsolutePath.EndsWith("/publish")
                || request.RequestUri.AbsolutePath.EndsWith("/receive")
                || request.RequestUri.AbsolutePath.Contains("/deliveries/") ? ApiKey : Bootstrap;
            Assert.Equal("Bearer", request.Headers.Authorization!.Scheme);
            Assert.Equal(expectedToken, request.Headers.Authorization.Parameter);
            if (request.Content is null)
                return next.Respond(default);
            Assert.Equal("application/json", request.Content.Headers.ContentType!.MediaType);
            using var stream = await request.Content.ReadAsStreamAsync(token);
            using var body = await JsonDocument.ParseAsync(stream, cancellationToken: token);
            return next.Respond(body.RootElement);
        });
        var client = new SpoolClient(Address, "demo", new ApiKeyCredentialProvider(ApiKey), factory, time);
        var admin = new SpoolAdministrationClient(Address, new BootstrapCredentialProvider(Bootstrap), factory, time);
        const string publicationSubject = "jobs.requested";
        var publication = new PublishMessage()
        {
            Target = PublishTarget.Topic("events"),
            Subject = publicationSubject,
            ContentType = "application/octet-stream",
            Payload = Payload,
            Headers = [new("first", "one"), new("first", "two")],
            CorrelationId = "request-1",
            DeduplicationKey = "stable",
            TimeToLive = TimeSpan.FromMilliseconds(300_001)
        };

        calls.Enqueue((HttpMethod.Post, demo + "/publish", body =>
        {
            Assert.Equal("topic", body.GetProperty("target").GetProperty("kind").GetString());
            Assert.Equal("events", body.GetProperty("target").GetProperty("name").GetString());
            Assert.Equal(publicationSubject, body.GetProperty("subject").GetString());
            Assert.Equal("application/octet-stream", body.GetProperty("contentType").GetString());
            Assert.Equal(Payload, body.GetProperty("payloadBase64").GetBytesFromBase64());
            Assert.Equal("request-1", body.GetProperty("correlationId").GetString());
            Assert.Equal("stable", body.GetProperty("deduplicationKey").GetString());
            Assert.Equal(300_001, body.GetProperty("ttlMs").GetInt64());
            Assert.Equal("two", body.GetProperty("headers")[1][1].GetString());
            return Receipt();
        }
        ));
        var receipt = await client.PublishAsync(publication);
        Assert.Equal("9223372036854775807", receipt.MessageId);
        Assert.Equal(Now, receipt.AcceptedAt);
        Assert.Equal(PublishOutcome.Created, receipt.Outcome);

        calls.Enqueue((HttpMethod.Post, demo + "/receive", body =>
        {
            Assert.Equal("subscription", body.GetProperty("target").GetProperty("kind").GetString());
            Assert.Equal("events", body.GetProperty("target").GetProperty("topic").GetString());
            Assert.Equal("audit", body.GetProperty("target").GetProperty("subscription").GetString());
            Assert.Equal(2, body.GetProperty("limit").GetInt32());
            Assert.Equal(4321, body.GetProperty("waitMs").GetInt32());
            return Json(new
            {
                deliveries = new[] { new
            {
                deliveryId = "101", attemptCount = 2, lease = new { token = LeaseToken, expiresAtUnixMs = expires.ToUnixTimeMilliseconds() },
                message = Message("topic", "events")
            } }
            });
        }
        ));
        var delivery = Assert.Single(await client.ReceiveAsync(DeliveryTarget.Subscription("events", "audit"),
            new ReceiveOptions { Limit = 2, Wait = TimeSpan.FromMilliseconds(4321) }));
        Assert.Equal("101", delivery.DeliveryId);
        Assert.Equal(2ul, delivery.AttemptCount);
        Assert.Equal("events", delivery.Message.Target.Name);
        Assert.Equal(Payload, delivery.Message.Payload.ToArray());
        Assert.Equal("request-1", delivery.Message.CorrelationId);
        Assert.Equal(TimeSpan.FromMinutes(5), delivery.Message.TimeToLive);
        Assert.Equal(new[] { new MessageHeader("first", "one"), new MessageHeader("first", "two") }, delivery.Message.Headers);
        Assert.Equal(expires, delivery.Lease.ExpiresAt);
        Assert.DoesNotContain(LeaseToken, delivery.Lease.ToString());
        Assert.DoesNotContain(LeaseToken, JsonSerializer.Serialize(delivery.Lease));

        foreach (var action in new[] { "renew", "complete", "abandon" })
            calls.Enqueue((HttpMethod.Post, $"{demo}/deliveries/101/{action}", body =>
            {
                Assert.Equal(LeaseToken, body.GetProperty("leaseToken").GetString());
                return action == "renew" ? Json(new { token = LeaseToken, expiresAtUnixMs = expires.AddSeconds(3).ToUnixTimeMilliseconds() })
                    : new HttpResponseMessage(HttpStatusCode.NoContent);
            }
            ));
        var renewed = await client.RenewAsync(delivery.Lease);
        Assert.Equal(expires.AddSeconds(3), renewed.ExpiresAt);
        await client.CompleteAsync(renewed);
        await client.AbandonAsync(renewed);
        var other = new SpoolClient(Address, "other", new ApiKeyCredentialProvider(ApiKey), factory, time);
        await Assert.ThrowsAsync<ArgumentException>(() => other.CompleteAsync(renewed));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => client.ReceiveAsync(queue, new ReceiveOptions { Wait = TimeSpan.FromTicks(1) }));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => client.PublishAsync(new PublishMessage
        {
            Target = PublishTarget.Queue("jobs"),
            Subject = publicationSubject,
            ContentType = "text/plain",
            Payload = Payload,
            TimeToLive = TimeSpan.FromSeconds(2) + TimeSpan.FromTicks(1)
        }));

        ExpectCreate(ns, "demo");
        ExpectGet(demo, new { name = "demo" });
        ExpectPage(ns, "demo");
        ExpectCreate(demo + "/queues", "jobs");
        ExpectPage(demo + "/queues", "jobs");
        ExpectCreate(demo + "/topics", "events");
        ExpectPage(demo + "/topics", "events");
        const string subscriptions = demo + "/topics/events/subscriptions";
        calls.Enqueue((HttpMethod.Post, subscriptions, body =>
        {
            Assert.Equal("audit", body.GetProperty("name").GetString());
            Assert.Equal("jobs.*", body.GetProperty("filters")[0].GetString());
            return Json(new { name = "audit", filters = new[] { "jobs.*" } }, HttpStatusCode.Created);
        }
        ));
        ExpectGet(subscriptions, new { subscriptions = new[] { new { name = "audit", filters = new[] { "jobs.*" } } } });
        calls.Enqueue((HttpMethod.Post, demo + "/dead-letters/query", body =>
        {
            Assert.Equal("queue", body.GetProperty("target").GetProperty("kind").GetString());
            Assert.Equal("jobs", body.GetProperty("target").GetProperty("name").GetString());
            Assert.Equal(7, body.GetProperty("limit").GetInt32());
            return Json(new
            {
                deadLetters = new[] { new
            {
                deliveryId = "101", attemptCount = 0, reason = "ttl_expired", deadLetteredAtUnixMs = Now.ToUnixTimeMilliseconds(),
                message = Message()
            } }
            });
        }
        ));
        calls.Enqueue((HttpMethod.Post, demo + "/api-keys", body =>
        {
            Assert.Equal("worker", body.GetProperty("application").GetString());
            return Json(new
            {
                keyId = KeyId,
                @namespace = "demo",
                application = "worker",
                createdAtUnixMs = Now.ToUnixTimeMilliseconds(),
                revokedAtUnixMs = (long?)null,
                apiKey = ApiKey
            }, HttpStatusCode.Created);
        }
        ));
        ExpectGet(demo + $"/api-keys?limit=1&after={KeyId}", new
        {
            items = new[] { new { keyId = KeyId, @namespace = "demo", application = "worker", createdAtUnixMs = Now.ToUnixTimeMilliseconds(),
                revokedAtUnixMs = Now.AddSeconds(1).ToUnixTimeMilliseconds() } },
            nextAfter = (string?)null
        });
        calls.Enqueue((HttpMethod.Post, demo + $"/api-keys/{KeyId}/revoke", body =>
        {
            Assert.Equal(JsonValueKind.Undefined, body.ValueKind);
            return new(HttpStatusCode.NoContent);
        }
        ));

        Assert.Equal("demo", (await admin.CreateNamespaceAsync("demo")).Name);
        Assert.Equal("demo", (await admin.GetNamespaceAsync("demo")).Name);
        Assert.Equal("demo", (await admin.ListNamespacesAsync(cursor)).NextAfter);
        Assert.Equal("jobs", (await admin.CreateQueueAsync("demo", "jobs")).Name);
        Assert.Equal("jobs", Assert.Single((await admin.ListQueuesAsync("demo", cursor)).Items).Name);
        Assert.Equal("events", (await admin.CreateTopicAsync("demo", "events")).Name);
        Assert.Equal("events", (await admin.ListTopicsAsync("demo", cursor)).NextAfter);
        Assert.Equal("audit", (await admin.CreateSubscriptionAsync("demo", "events", new("audit", ["jobs.*"]))).Name);
        Assert.Equal("jobs.*", Assert.Single(Assert.Single(await admin.ListSubscriptionsAsync("demo", "events")).Filters));
        var letter = Assert.Single(await admin.QueryDeadLettersAsync("demo", queue, 7));
        Assert.Equal("ttl_expired", letter.Reason);
        Assert.Equal(Now, letter.DeadLetteredAt);
        var issued = await admin.CreateApiKeyAsync("demo", "worker");
        Assert.Equal(ApiKey, issued.RevealApiKey());
        Assert.DoesNotContain(ApiKey, issued.ToString());
        Assert.DoesNotContain(ApiKey, JsonSerializer.Serialize(issued));
        Assert.Equal(Now.AddSeconds(1), Assert.Single((await admin.ListApiKeysAsync("demo", new(1, KeyId))).Items).RevokedAt);
        await admin.RevokeApiKeyAsync("demo", KeyId);
        Assert.Empty(calls);

        void ExpectCreate(string path, string name) => calls.Enqueue((HttpMethod.Post, path, body =>
        {
            Assert.Equal(name, body.GetProperty("name").GetString());
            return Json(new { name }, HttpStatusCode.Created);
        }
        ));
        void ExpectGet(string path, object response) => calls.Enqueue((HttpMethod.Get, path, body =>
        {
            Assert.Equal(JsonValueKind.Undefined, body.ValueKind);
            return Json(response);
        }
        ));
        void ExpectPage(string path, string name) =>
            ExpectGet(path + "?limit=1&after=a", new { items = new[] { new { name } }, nextAfter = name });
    }

    [Fact]
    public async Task Client_uses_confirmed_monotonic_lease_deadlines_after_clock_rollback()
    {
        foreach (var (receiveExpiry, renewExpiry, checkAt, canComplete) in new (int, int?, int, bool)[]
        {
            (30, null, 35, false),
            (60, null, 35, false),
            (30, 30, 35, false),
            (30, 20, 25, false),
            (30, 31, 32, false),
            (30, 40, 35, true)
        })
        {
            var time = new TestClock();
            int settlements = 0;
            var client = Make(Factory.From(request =>
            {
                string path = request.RequestUri!.AbsolutePath;
                if (path.EndsWith("/receive"))
                {
                    return Json(new
                    {
                        deliveries = new[] { new
                    {
                        deliveryId = "101", attemptCount = 1, lease = new { token = LeaseToken,
                            expiresAtUnixMs = Now.AddSeconds(receiveExpiry).ToUnixTimeMilliseconds() },
                        message = Message()
                    } }
                    });
                }
                if (path.EndsWith("/renew"))
                {
                    Assert.NotNull(renewExpiry);
                    return Json(new { token = LeaseToken, expiresAtUnixMs = Now.AddSeconds(renewExpiry.Value).ToUnixTimeMilliseconds() });
                }
                Assert.EndsWith("/complete", path);
                settlements++;
                return new HttpResponseMessage(HttpStatusCode.NoContent);
            }), time);

            var original = Assert.Single(await client.ReceiveAsync(Queue, new())).Lease;
            time.Advance(10);
            time.Adjust(Now.AddSeconds(5));
            var lease = renewExpiry is null ? original : await client.RenewAsync(original);
            time.Advance(checkAt - 10);
            time.Adjust(Now.AddSeconds(15));
            Assert.True(time.GetUtcNow() < lease.ExpiresAt);

            if (canComplete)
            {
                await Assert.ThrowsAsync<SpoolLeaseExpiredException>(() => client.CompleteAsync(original));
                await client.CompleteAsync(lease);
                Assert.Equal(1, settlements);
            }
            else
            {
                var error = await Assert.ThrowsAsync<SpoolLeaseExpiredException>(() => client.CompleteAsync(lease));
                Assert.Equal(SpoolFailureOutcome.NotSubmitted, error.Outcome);
                Assert.Equal(0, settlements);
            }
        }
    }

    [Fact]
    public async Task Client_maps_errors_and_enforces_transport_limits()
    {
        var time = new TestClock();
        foreach (var (status, code, expected) in new[]
        {
            (HttpStatusCode.Unauthorized, "unauthorized", typeof(SpoolAuthenticationException)),
            (HttpStatusCode.Forbidden, "forbidden", typeof(SpoolForbiddenException)),
            (HttpStatusCode.Conflict, "lease_lost", typeof(SpoolLeaseLostException)),
            (HttpStatusCode.Conflict, "deduplication_conflict", typeof(SpoolDeduplicationConflictException)),
            (HttpStatusCode.TooManyRequests, "rate_limited", typeof(SpoolRateLimitedException)),
            (HttpStatusCode.ServiceUnavailable, "broker_unavailable", typeof(SpoolApiException))
        })
        {
            var client = Make(Factory.From(_ =>
            {
                var response = Error(status, code);
                response.Headers.RetryAfter = new RetryConditionHeaderValue(Now.AddSeconds(2));
                return response;
            }), time);
            var error = Assert.IsAssignableFrom<SpoolApiException>(
                await Record.ExceptionAsync(() => client.CompleteAsync(Lease(time))));
            Assert.IsType(expected, error);
            Assert.Equal(status, error.StatusCode);
            Assert.Equal(code, error.ErrorCode);
            Assert.DoesNotContain(Secret, error.ToString());
            if (error is SpoolRateLimitedException rate)
                Assert.Equal(TimeSpan.FromSeconds(2), rate.RetryAfter);
        }
        var garbage = Make(Factory.From(_ => new HttpResponseMessage(HttpStatusCode.Created)
        {
            Content = new StringContent("{" + Secret, Encoding.UTF8, "application/json")
        }), time);
        var malformed = await Assert.ThrowsAsync<SpoolProtocolException>(() => garbage.PublishAsync(Publication()));
        Assert.Equal(SpoolFailureOutcome.Unknown, malformed.Outcome);
        Assert.DoesNotContain(Secret, malformed.ToString());

        var tooLarge = await Assert.ThrowsAsync<SpoolProtocolException>(() => garbage.PublishAsync(new PublishMessage
        {
            Target = PublishTarget.Queue("jobs"),
            Subject = new string('x', HttpJson.MaxRequestBytes),
            ContentType = "text/plain",
            Payload = Payload
        }));
        Assert.Equal(SpoolFailureOutcome.NotSubmitted, tooLarge.Outcome);
        Assert.Throws<ArgumentException>(() => new SpoolClient(new Uri("http://localhost:3000"), "demo", new ApiKeyCredentialProvider(ApiKey)));
        Assert.Throws<ArgumentException>(() => new SpoolClient(new Uri("https://user:pass@example.test"), "demo", new ApiKeyCredentialProvider(ApiKey)));

        int dispatched = 0;
        var never = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        var blockedCredentials = new SpoolClient(Address, "demo", new UnresponsiveProvider(never.Task),
            Factory.From(_ => { dispatched++; return Receipt(); }), time);
        var blockedRequest = blockedCredentials.PublishAsync(Publication());
        time.Advance(15);
        var beforeDispatch = await Assert.ThrowsAsync<SpoolTransportException>(() => Await(blockedRequest));
        Assert.True(beforeDispatch.TimedOut);
        Assert.Equal(SpoolFailureOutcome.NotSubmitted, beforeDispatch.Outcome);
        Assert.Equal(0, dispatched);
        never.TrySetResult(ApiKey);

        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(server => server.Listen(IPAddress.Loopback, 0));
        await using var server = builder.Build();
        var bodyFlushed = Signal();
        int destinationHits = 0;
        server.MapPost("/redirect/v1/namespaces/demo/publish", () => Results.Redirect("/destination", preserveMethod: true));
        server.MapPost("/destination", () => { Interlocked.Increment(ref destinationHits); return Results.Ok(); });
        server.MapPost("/stream/v1/namespaces/demo/publish", async (HttpContext context) =>
        {
            context.Response.StatusCode = 201;
            context.Response.ContentType = "application/json";
            var bytes = new byte[64 * 1024];
            for (int i = 0; i <= HttpJson.MaxSuccessBytes / bytes.Length; i++)
                await context.Response.Body.WriteAsync(bytes, context.RequestAborted);
        });
        server.MapPost("/slow/v1/namespaces/demo/publish", async (HttpContext context) =>
        {
            context.Response.StatusCode = 201;
            context.Response.ContentType = "application/json";
            await context.Response.WriteAsync("{", context.RequestAborted);
            await context.Response.Body.FlushAsync(context.RequestAborted);
            bodyFlushed.TrySetResult();
            try { await Task.Delay(Timeout.InfiniteTimeSpan, context.RequestAborted); }
            catch (OperationCanceledException) when (context.RequestAborted.IsCancellationRequested) { }
        });
        await server.StartAsync();
        try
        {
            SpoolClient At(string prefix) => new(new Uri(server.Urls.Single() + "/" + prefix),
                "demo", new ApiKeyCredentialProvider(ApiKey), time);
            var redirect = await Assert.ThrowsAsync<SpoolProtocolException>(() => At("redirect").PublishAsync(Publication()));
            Assert.Equal(HttpStatusCode.TemporaryRedirect, redirect.StatusCode);
            Assert.Equal(0, destinationHits);
            var large = await Assert.ThrowsAsync<SpoolProtocolException>(() => At("stream").PublishAsync(Publication()));
            Assert.Contains("size limit", large.Message);

            var pending = At("slow").PublishAsync(Publication());
            await Await(bodyFlushed.Task);
            time.Advance(15);
            var timeout = await Assert.ThrowsAsync<SpoolTransportException>(() => Await(pending));
            Assert.True(timeout.TimedOut);
            Assert.Equal(SpoolFailureOutcome.Unknown, timeout.Outcome);
        }
        finally { await server.StopAsync(); }
    }

    [Fact]
    public async Task Publisher_retries_with_identical_request_snapshot()
    {
        var payload = Payload.ToArray();
        var time = new TestClock();
        var bodies = new List<byte[]>();
        var client = Make(new Factory(async (_, request, token) =>
        {
            bodies.Add(await request.Content!.ReadAsByteArrayAsync(token));
            if (bodies.Count == 1)
            {
                payload[0] = 32;
                throw new HttpRequestException(Secret);
            }
            return Receipt(created: false);
        }), time);
        var publish = client.PublishAsync(Publication("stable", payload));
        await time.WaitForTimerAsync(delay => delay.TotalMilliseconds is >= 250 and <= 300);
        time.Advance(1);
        var result = await Await(publish);
        Assert.Equal(PublishOutcome.Existing, result.Outcome);
        Assert.Equal(Now, result.AcceptedAt);
        Assert.Equal(2, bodies.Count);
        Assert.Equal(bodies[0], bodies[1]);
        using var body = JsonDocument.Parse(bodies[1]);
        Assert.Equal("stable", body.RootElement.GetProperty("deduplicationKey").GetString());
        Assert.Equal(300_000, body.RootElement.GetProperty("ttlMs").GetInt32());
        Assert.Equal(Payload, body.RootElement.GetProperty("payloadBase64").GetBytesFromBase64());
    }

    [Fact]
    public async Task Client_does_not_retry_ambiguous_mutations()
    {
        int requests = 0;
        var time = new TestClock();
        var factory = Factory.From(_ =>
        {
            requests++;
            throw new HttpRequestException(Secret);
        });
        var client = Make(factory, time);
        var admin = new SpoolAdministrationClient(Address, new BootstrapCredentialProvider(Bootstrap), factory, time);
        var lease = Lease(time);
        foreach (Func<Task> send in new Func<Task>[]
        {
            () => client.PublishAsync(Publication()), () => client.ReceiveAsync(Queue, new()),
            () => client.CompleteAsync(lease), () => client.AbandonAsync(lease), () => client.RenewAsync(lease),
            () => admin.CreateApiKeyAsync("demo", "worker"), () => admin.RevokeApiKeyAsync("demo", KeyId),
            () => admin.CreateQueueAsync("demo", "delayed")
        })
        {
            int before = requests;
            var error = await Assert.ThrowsAsync<SpoolTransportException>(send);
            Assert.Equal(SpoolFailureOutcome.Unknown, error.Outcome);
            Assert.DoesNotContain(Secret, error.ToString());
            Assert.Equal(before + 1, requests);
        }
        var unverified = Make(Factory.From(_ =>
        {
            requests++;
            return Error(HttpStatusCode.TooManyRequests, Secret);
        }), time);
        var apiError = await Assert.ThrowsAsync<SpoolApiException>(() => unverified.PublishAsync(Publication()));
        Assert.Equal("unknown_error", apiError.ErrorCode);
        Assert.Equal(SpoolFailureOutcome.Unknown, apiError.Outcome);
        Assert.Equal(9, requests);

        int cappedAttempts = 0;
        var confirmed = new SpoolAdministrationClient(Address, new BootstrapCredentialProvider(Bootstrap),
            Factory.From(_ =>
            {
                cappedAttempts++;
                var response = Error(HttpStatusCode.TooManyRequests, "request_capacity_exhausted");
                response.Headers.RetryAfter = new RetryConditionHeaderValue(TimeSpan.FromSeconds(16));
                return response;
            }), time);
        var limited = await Assert.ThrowsAsync<SpoolRateLimitedException>(() => confirmed.CreateQueueAsync("demo", "denied"));
        Assert.Equal(SpoolFailureOutcome.Rejected, limited.Outcome);
        Assert.Equal(1, cappedAttempts);

        int uncertainAttempts = 0;
        var uncertain = Make(Factory.From(_ => ++uncertainAttempts == 1
            ? throw new HttpRequestException(Secret)
            : Error(HttpStatusCode.Forbidden, "forbidden")), time);
        var uncertainResult = uncertain.PublishAsync(Publication("stable"));
        await time.WaitForTimerAsync(delay => delay.TotalMilliseconds is >= 250 and <= 300);
        time.Advance(1);
        var rejected = await Assert.ThrowsAsync<SpoolForbiddenException>(() => Await(uncertainResult));
        Assert.Equal(SpoolFailureOutcome.Unknown, rejected.Outcome);
        Assert.Equal(2, uncertainAttempts);

    }

    private sealed class UnresponsiveProvider(Task<string> pending) : ICredentialProvider
    {
        public ValueTask<string> GetTokenAsync(CancellationToken cancellationToken = default) => new(pending);
    }

    private static SpoolClient Make(Factory factory, TimeProvider time) =>
        new(Address, "demo", new ApiKeyCredentialProvider(ApiKey), factory, time);
}
