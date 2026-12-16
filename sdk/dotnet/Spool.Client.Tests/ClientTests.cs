using System.Net;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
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
            Assert.Equal(request.RequestUri!.AbsolutePath.EndsWith("/receive")
                ? HttpResources.PollClient : HttpResources.BrokerClient, name);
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
            Assert.False(body.TryGetProperty("orderingKey", out _));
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

        foreach (var action in new[] { "renew", "complete", "abandon", "dead-letter" })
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
        await client.DeadLetterAsync(renewed);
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
                revokedAtUnixMs = Now.AddSeconds(1).ToUnixTimeMilliseconds(), expiresAtUnixMs = Now.AddDays(1).ToUnixTimeMilliseconds() } },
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
        Assert.Null(issued.Info.ExpiresAt);
        Assert.DoesNotContain(ApiKey, issued.ToString());
        Assert.DoesNotContain(ApiKey, JsonSerializer.Serialize(issued));
        var metadata = Assert.Single((await admin.ListApiKeysAsync("demo", new(1, KeyId))).Items);
        Assert.Equal(Now.AddSeconds(1), metadata.RevokedAt);
        Assert.Equal(Now.AddDays(1), metadata.ExpiresAt);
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
    public async Task Administration_registration_keeps_management_origin_and_credentials_separate()
    {
        var management = new Uri("https://ops.example.test/");
        const string managementToken = "management.access.token";
        var managementCredentials = new UnresponsiveProvider(Task.FromResult(managementToken));
        var services = new ServiceCollection();
        services.AddSpool(options => options.BaseAddress = Address)
            .UseApiKey(ApiKey)
            .UseAdministration(management, managementCredentials);
        services.AddSingleton<IHttpClientFactory>(Factory.From(request =>
        {
            var uri = Assert.IsType<Uri>(request.RequestUri, exactMatch: false);
            Assert.Equal(HttpMethod.Post, request.Method);
            Assert.Equal("Bearer", request.Headers.Authorization?.Scheme);
            if (uri.AbsolutePath == "/v1/namespaces/demo/queues")
            {
                Assert.Equal(new Uri(management, uri.AbsolutePath), uri);
                Assert.Equal(managementToken, request.Headers.Authorization?.Parameter);
                return Json(new { name = "jobs" }, HttpStatusCode.Created);
            }

            Assert.Equal(new Uri(Address, "/v1/namespaces/demo/publish"), uri);
            Assert.Equal(ApiKey, request.Headers.Authorization?.Parameter);
            return Receipt();
        }));

        using var provider = services.BuildServiceProvider();
        var admin = provider.GetRequiredService<ISpoolAdministrationClient>();
        Assert.Equal("jobs", (await admin.CreateQueueAsync("demo", "jobs")).Name);
        var client = provider.GetRequiredService<ISpoolClient>();
        Assert.Equal(PublishOutcome.Created, (await client.PublishAsync(Publication())).Outcome);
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
    public async Task Client_requires_the_expected_response_for_each_settlement_operation()
    {
        var time = new TestClock();
        var lease = Lease(time);
        var jsonLease = Make(Factory.From(_ => Json(new
        {
            token = LeaseToken,
            expiresAtUnixMs = lease.ExpiresAt.ToUnixTimeMilliseconds()
        })), time);

        await Assert.ThrowsAsync<SpoolProtocolException>(() => jsonLease.CompleteAsync(lease));
        await Assert.ThrowsAsync<SpoolProtocolException>(() => jsonLease.AbandonAsync(lease));

        var noContent = Make(Factory.From(_ => new HttpResponseMessage(HttpStatusCode.NoContent)), time);
        await Assert.ThrowsAsync<SpoolProtocolException>(() => noContent.RenewAsync(lease));

        var differentToken = Make(Factory.From(_ => Json(new
        {
            token = "550e8400-e29b-41d4-a716-446655440001",
            expiresAtUnixMs = lease.ExpiresAt.AddSeconds(10).ToUnixTimeMilliseconds()
        })), time);
        var failure = await Assert.ThrowsAsync<SpoolProtocolException>(() => differentToken.RenewAsync(lease));
        Assert.Equal(SpoolFailureOutcome.Unknown, failure.Outcome);
    }

    [Fact]
    public async Task Client_classifies_shared_broker_error_responses()
    {
        using var fixture = typeof(ClientTests).Assembly.GetManifestResourceStream("broker_v1_errors.json")
            ?? throw new InvalidOperationException("The broker error fixture was not embedded.");
        using var contract = await JsonDocument.ParseAsync(fixture);
        var time = new TestClock();

        foreach (var entry in contract.RootElement.EnumerateArray())
        {
            var status = (HttpStatusCode)entry.GetProperty("status").GetInt32();
            var body = entry.GetProperty("body");
            var expectedCode = body.GetProperty("code").GetString();
            var expectedException = entry.GetProperty("sdkException").GetString();
            var expectedOutcome = Enum.Parse<SpoolFailureOutcome>(entry.GetProperty("mutationOutcome").GetString()!);
            var retryAfter = entry.TryGetProperty("retryAfter", out var delay)
                ? TimeSpan.FromSeconds(delay.GetInt32()) : (TimeSpan?)null;

            var client = Make(Factory.From(_ =>
            {
                var response = Json(body, status);
                if (retryAfter is { } delta)
                    response.Headers.RetryAfter = new RetryConditionHeaderValue(delta);
                if (entry.TryGetProperty("wwwAuthenticate", out var challenge))
                    response.Headers.WwwAuthenticate.ParseAdd(challenge.GetString()!);
                return response;
            }), time);

            var error = await Assert.ThrowsAnyAsync<SpoolApiException>(() => client.CompleteAsync(Lease(time)));
            Assert.Equal((status, expectedCode, expectedException, expectedOutcome, retryAfter),
                (error.StatusCode, error.ErrorCode, error.GetType().Name, error.Outcome,
                    (error as SpoolRateLimitedException)?.RetryAfter));
            Assert.DoesNotContain(body.GetProperty("message").GetString()!, error.ToString());
        }
    }

    [Fact]
    public async Task Client_enforces_transport_limits()
    {
        var time = new TestClock();
        var dateLimited = Make(Factory.From(_ =>
        {
            var response = Error(HttpStatusCode.TooManyRequests, "rate_limited");
            response.Headers.RetryAfter = new RetryConditionHeaderValue(Now.AddSeconds(2));
            return response;
        }), time);
        var rate = await Assert.ThrowsAsync<SpoolRateLimitedException>(() => dateLimited.CompleteAsync(Lease(time)));
        Assert.Equal(TimeSpan.FromSeconds(2), rate.RetryAfter);
        Assert.DoesNotContain(Secret, rate.ToString());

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
            throw new HttpRequestException(HttpRequestError.ConnectionError, Secret);
        });
        var client = Make(factory, time);
        var admin = new SpoolAdministrationClient(Address, new BootstrapCredentialProvider(Bootstrap), factory, time);
        var lease = Lease(time);
        foreach (Func<Task> send in new Func<Task>[]
        {
            () => client.PublishAsync(Publication()), () => client.ReceiveAsync(Queue, new()),
            () => client.CompleteAsync(lease), () => client.AbandonAsync(lease), () => client.RenewAsync(lease),
            () => client.DeadLetterAsync(lease),
            () => admin.CreateApiKeyAsync("demo", "worker"), () => admin.RevokeApiKeyAsync("demo", KeyId),
            () => admin.CreateQueueAsync("demo", "delayed")
        })
        {
            int before = requests;
            var error = await Assert.ThrowsAsync<SpoolTransportException>(send);
            Assert.Equal(SpoolFailureOutcome.Unknown, error.Outcome);
            Assert.Equal(HttpRequestError.ConnectionError, error.TransportError);
            Assert.DoesNotContain(Secret, error.ToString());
            Assert.Equal(before + 1, requests);
        }
        foreach (var response in new Func<HttpResponseMessage>[]
        {
            () => Error(HttpStatusCode.TooManyRequests, Secret),
            () => Error(HttpStatusCode.TooManyRequests, "forbidden"),
            () => Error(HttpStatusCode.Forbidden, "rate_limited"),
            () => new HttpResponseMessage(HttpStatusCode.TooManyRequests)
            {
                Content = new StringContent("""{"code":"rate_limited"}""", Encoding.UTF8, "application/json")
            }
        })
        {
            int before = requests;
            var unverified = Make(Factory.From(_ =>
            {
                requests++;
                return response();
            }), time);
            var apiError = await Assert.ThrowsAsync<SpoolApiException>(() => Await(unverified.PublishAsync(Publication())));
            Assert.Equal("unknown_error", apiError.ErrorCode);
            Assert.Equal(SpoolFailureOutcome.Unknown, apiError.Outcome);
            Assert.Equal(before + 1, requests);
        }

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

    [Theory]
    [InlineData(false, SpoolFailureOutcome.Rejected)]
    [InlineData(true, SpoolFailureOutcome.Unknown)]
    public async Task Cancellation_during_publish_backoff_preserves_the_last_known_outcome(
        bool ambiguous, SpoolFailureOutcome expected)
    {
        var time = new TestClock();
        using var caller = new CancellationTokenSource();
        int requests = 0;
        var client = Make(Factory.From(_ =>
        {
            requests++;
            if (ambiguous)
                throw new HttpRequestException("Lost response.");
            return Error(HttpStatusCode.TooManyRequests, "rate_limited");
        }), time);

        var publish = client.PublishAsync(Publication("retry-key"), caller.Token);
        await time.WaitForTimerAsync(delay => delay.TotalMilliseconds is >= 250 and <= 300);
        caller.Cancel();

        var error = await Assert.ThrowsAsync<SpoolOperationCanceledException>(() => Await(publish));
        Assert.Equal(expected, error.Outcome);
        Assert.Null(error.ReceiptId);
        Assert.Equal(1, requests);
    }

    [Fact]
    public async Task Client_retries_a_mutation_after_a_confirmed_broker_rate_limit()
    {
        var time = new TestClock();
        int attempts = 0;
        var client = Make(Factory.From(_ =>
        {
            if (++attempts == 1)
            {
                var rejection = Error(HttpStatusCode.TooManyRequests, "rate_limited");
                rejection.Headers.RetryAfter = new RetryConditionHeaderValue(TimeSpan.FromSeconds(1));
                return rejection;
            }
            return Receipt();
        }), time);

        var publish = client.PublishAsync(Publication());
        await time.WaitForTimerAsync(delay => delay == TimeSpan.FromSeconds(1));
        time.Advance(0.5);
        Assert.Equal(1, attempts);
        time.Advance(0.5);
        Assert.Equal(PublishOutcome.Created, (await Await(publish)).Outcome);
        Assert.Equal(2, attempts);
    }

    [Fact]
    public async Task Client_preserves_batch_complete_wire_contract()
    {
        var time = new TestClock();
        var leases = new[] { Lease(time, id: "102"), Lease(time, id: "101") };
        int calls = 0;
        int response = 0;
        var client = Make(new Factory(async (_, request, token) =>
        {
            calls++;
            Assert.Equal(HttpMethod.Post, request.Method);
            Assert.Equal("/v1/namespaces/demo/deliveries/complete-batch", request.RequestUri!.AbsolutePath);
            Assert.Equal(ApiKey, request.Headers.Authorization!.Parameter);
            using var json = JsonDocument.Parse(await request.Content!.ReadAsByteArrayAsync(token));
            var entries = json.RootElement.GetProperty("settlements").EnumerateArray().ToArray();
            Assert.Equal(new[] { "102", "101" }, entries.Select(entry => entry.GetProperty("deliveryId").GetString()));
            Assert.All(entries, entry => Assert.Equal(LeaseToken, entry.GetProperty("leaseToken").GetString()));
            var result = response switch
            {
                1 => new[] { ("101", "completed"), ("102", "lease_lost") },
                2 => new[] { ("102", "unknown"), ("101", "lease_lost") },
                3 => new[] { ("102", "completed") },
                _ => new[] { ("102", "completed"), ("101", "lease_lost") }
            };
            return Json(new { results = result.Select(item => new { deliveryId = item.Item1, status = item.Item2 }) });
        }), time);

        Assert.Equal(new[]
        {
            new CompleteResult("102", CompleteStatus.Completed),
            new CompleteResult("101", CompleteStatus.LeaseLost)
        }, await client.CompleteBatchAsync(leases));

        Assert.Throws<ArgumentException>(() => { _ = client.CompleteBatchAsync([leases[0], leases[0]]); });
        Assert.ThrowsAny<ArgumentException>(() => { _ = client.CompleteBatchAsync([]); });
        Assert.ThrowsAny<ArgumentException>(() =>
        {
            _ = client.CompleteBatchAsync(Enumerable.Repeat(leases[0], 17).ToArray());
        });
        Assert.Throws<ArgumentException>(() =>
        {
            _ = client.CompleteBatchAsync(
                [new(Address, "other", "103", LeaseToken, time.GetUtcNow().AddSeconds(30), time)]);
        });
        Assert.Throws<ArgumentException>(() =>
        {
            _ = client.CompleteBatchAsync(
                [new(new Uri("https://another.example.test"), "demo", "103", LeaseToken, time.GetUtcNow().AddSeconds(30), time)]);
        });
        Assert.Equal(1, calls);

        for (response = 1; response <= 3; response++)
        {
            var invalid = await Assert.ThrowsAsync<SpoolProtocolException>(() => client.CompleteBatchAsync(leases));
            Assert.Equal(SpoolFailureOutcome.Unknown, invalid.Outcome);
            Assert.DoesNotContain(LeaseToken, invalid.ToString());
        }
        Assert.Equal(4, calls);
    }

    [Fact]
    public async Task Client_preserves_batch_settlement_deadlines_and_outcomes()
    {
        var time = new TestClock();
        int calls = 0;
        var entered = Signal();
        var client = Make(new Factory(async (_, _, token) =>
        {
            Interlocked.Increment(ref calls);
            entered.TrySetResult();
            await Task.Delay(Timeout.InfiniteTimeSpan, token);
            throw new InvalidOperationException("The request should have been canceled.");
        }), time);

        var leases = new[] { Lease(time, 30, "102"), Lease(time, 2, "101") };
        var pending = client.CompleteBatchAsync(leases);
        await Await(entered.Task);
        await time.WaitForTimerAsync(duration => duration == TimeSpan.FromSeconds(2));
        time.Adjust(Now.AddSeconds(-60));
        time.Advance(2);
        var timeout = await Assert.ThrowsAsync<SpoolTransportException>(() => Await(pending));
        Assert.True(timeout.TimedOut);
        Assert.Equal(SpoolFailureOutcome.Unknown, timeout.Outcome);

        var expired = await Assert.ThrowsAsync<SpoolLeaseExpiredException>(() => client.CompleteBatchAsync(leases));
        Assert.Equal(SpoolFailureOutcome.NotSubmitted, expired.Outcome);
        Assert.Equal(1, calls);

        entered = Signal();
        using var caller = new CancellationTokenSource();
        pending = client.CompleteBatchAsync([Lease(time)], caller.Token);
        await Await(entered.Task);
        await time.WaitForTimerAsync(duration => duration == TimeSpan.FromSeconds(5));
        caller.Cancel();
        var canceled = await Assert.ThrowsAsync<SpoolOperationCanceledException>(() => Await(pending));
        Assert.Equal(SpoolFailureOutcome.Unknown, canceled.Outcome);
        var preCanceled = await Assert.ThrowsAsync<SpoolOperationCanceledException>(
            () => client.CompleteBatchAsync([Lease(time)], caller.Token));
        Assert.Equal(SpoolFailureOutcome.NotSubmitted, preCanceled.Outcome);
        Assert.Equal(2, calls);

        var lost = Make(Factory.From(_ =>
        {
            calls++;
            throw new HttpRequestException("lost response");
        }), time);
        var transport = await Assert.ThrowsAsync<SpoolTransportException>(() => lost.CompleteBatchAsync([Lease(time)]));
        Assert.Equal(SpoolFailureOutcome.Unknown, transport.Outcome);
        var rateLimited = Make(Factory.From(_ =>
        {
            calls++;
            return Error(HttpStatusCode.TooManyRequests, "rate_limited");
        }), time);
        var limited = await Assert.ThrowsAsync<SpoolRateLimitedException>(() => rateLimited.CompleteBatchAsync([Lease(time)]));
        Assert.Equal(SpoolFailureOutcome.Rejected, limited.Outcome);
        Assert.Equal(4, calls);
    }

    private sealed class UnresponsiveProvider(Task<string> pending) : ICredentialProvider
    {
        public ValueTask<string> GetTokenAsync(CancellationToken cancellationToken = default) => new(pending);
    }

    private static SpoolClient Make(Factory factory, TimeProvider time) =>
        new(Address, "demo", new ApiKeyCredentialProvider(ApiKey), factory, time);
}
