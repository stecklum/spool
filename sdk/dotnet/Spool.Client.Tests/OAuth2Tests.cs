using System.Net;
using System.Text;
using Spool.Client.Protocol;
using static Spool.Client.Tests.TestSupport;

namespace Spool.Client.Tests;

public sealed class OAuth2Tests
{
    [Fact]
    public async Task OAuth2_provider_coalesces_concurrent_token_requests()
    {
        var time = new TestClock();
        var entered = Signal();
        var release = Signal();
        int refreshes = 0;
        int brokerCalls = 0;
        var factory = new Factory(async (name, request, token) =>
        {
            if (name == HttpResources.BrokerClient)
            {
                Assert.Equal("jwt-2", request.Headers.Authorization!.Parameter);
                Assert.Equal("broker.example.test", request.RequestUri!.Host);
                Assert.DoesNotContain(Secret, await request.Content!.ReadAsStringAsync(token));
                Interlocked.Increment(ref brokerCalls);
                return Receipt();
            }

            Assert.Equal(HttpResources.TokenClient, name);
            Assert.Equal(HttpMethod.Post, request.Method);
            Assert.Equal("https://issuer.example.test/token", request.RequestUri!.AbsoluteUri);
            Assert.Null(request.Headers.Authorization);
            Assert.Equal("application/x-www-form-urlencoded", request.Content!.Headers.ContentType!.MediaType);
            var form = await request.Content.ReadAsStringAsync(token);
            Assert.Contains("grant_type=client_credentials", form);
            Assert.Contains("client_id=worker", form);
            Assert.Contains("client_secret=" + Secret, form);
            Assert.Contains("scope=spool%3Apublish", form);
            int generation = Interlocked.Increment(ref refreshes);
            entered.TrySetResult();
            await release.Task.WaitAsync(token);
            return Token($"jwt-{generation}");
        });
        var provider = Provider(factory, time);
        var initial = Requests(provider);
        await Await(entered.Task);
        Assert.Equal(1, refreshes);
        release.TrySetResult();
        Assert.All(await Await(initial), token => Assert.Equal("jwt-1", token));

        time.Advance(269);
        Assert.Equal("jwt-1", await provider.GetTokenAsync());
        time.Advance(1);
        Assert.All(await Await(Requests(provider)), token => Assert.Equal("jwt-2", token));
        Assert.Equal(2, refreshes);

        var broker = new SpoolClient(Address, "demo", provider, factory, time);
        Assert.Equal(PublishOutcome.Created, (await broker.PublishAsync(Publication())).Outcome);
        Assert.Equal(1, brokerCalls);
        Assert.Equal(2, refreshes);
    }

    [Fact]
    public async Task OAuth2_provider_sends_a_fresh_client_assertion_and_exact_resource_on_refresh()
    {
        var time = new TestClock();
        int assertions = 0;
        int exchanges = 0;
        var factory = new Factory(async (name, request, token) =>
        {
            Assert.Equal(HttpResources.TokenClient, name);
            var form = (await request.Content!.ReadAsStringAsync(token)).Split('&')
                .Select(pair => pair.Split('=', 2))
                .ToDictionary(pair => pair[0], pair => WebUtility.UrlDecode(pair[1]));
            int exchange = ++exchanges;
            Assert.Equal("client_credentials", form["grant_type"]);
            Assert.Equal("provisioner", form["client_id"]);
            Assert.Equal("urn:ietf:params:oauth:client-assertion-type:jwt-bearer", form["client_assertion_type"]);
            Assert.Equal($"header.payload.signature-{exchange}", form["client_assertion"]);
            Assert.Equal("https://ops.example.test", form["resource"]);
            Assert.DoesNotContain("client_secret", form.Keys);
            return Token($"management-{exchange}");
        });
        var provider = new OAuth2CredentialProvider(new()
        {
            TokenEndpoint = new("https://issuer.example.test/token"),
            ClientId = "provisioner",
            Resource = new("https://ops.example.test"),
            ClientAssertionProvider = _ => ValueTask.FromResult($"header.payload.signature-{++assertions}")
        }, factory, time);

        Assert.All(await Await(Requests(provider)), token => Assert.Equal("management-1", token));
        Assert.Equal(1, assertions);
        time.Advance(270);
        Assert.All(await Await(Requests(provider)), token => Assert.Equal("management-2", token));
        Assert.Equal(2, assertions);
        Assert.Equal(2, exchanges);
    }

    [Fact]
    public async Task OAuth2_provider_validates_client_authentication_before_sending_requests()
    {
        var time = new TestClock();
        var factory = Factory.From(_ => throw new InvalidOperationException("The token endpoint must not be used."));
        Func<CancellationToken, ValueTask<string>> assertion = _ => ValueTask.FromResult("header.payload.signature");
        Assert.Throws<ArgumentException>(() => Make());
        Assert.Throws<ArgumentException>(() => Make(Secret, assertion));
        Assert.Throws<ArgumentException>(() => Make(clientAssertion: assertion, resource: new("relative", UriKind.Relative)));
        Assert.Throws<ArgumentException>(() => Make(clientAssertion: assertion, resource: new("https://broker.example.test/#fragment")));

        var invalid = Make(clientAssertion: _ => ValueTask.FromResult("header..signature"));
        await Assert.ThrowsAsync<SpoolCredentialException>(() => invalid.GetTokenAsync().AsTask());
        var failed = Make(clientAssertion: _ => throw new InvalidOperationException(Secret));
        var error = await Assert.ThrowsAsync<SpoolCredentialException>(() => failed.GetTokenAsync().AsTask());
        Assert.DoesNotContain(Secret, error.ToString());

        var pending = new TaskCompletionSource<string>();
        var waiting = Make(clientAssertion: _ => new(pending.Task));
        var refresh = waiting.GetTokenAsync().AsTask();
        time.Advance(5);
        await Assert.ThrowsAsync<SpoolCredentialException>(() => Await(refresh));

        OAuth2CredentialProvider Make(string? secret = null, Func<CancellationToken, ValueTask<string>>? clientAssertion = null,
            Uri? resource = null) => new(new()
        {
            TokenEndpoint = new("https://issuer.example.test/token"),
            ClientId = "worker",
            ClientSecret = secret,
            ClientAssertionProvider = clientAssertion,
            Resource = resource
        }, factory, time);

    }

    [Fact]
    public async Task OAuth2_provider_rejects_invalid_tokens_and_failed_refreshes()
    {
        var time = new TestClock();
        foreach (var failure in new Func<HttpResponseMessage>[]
        {
            () => Token("", expires: 5),
            () => Token(new string('x', 16 * 1024 + 1)),
            () => Token("line\r\nbreak"),
            () => Token("access", "Basic"),
            () => Token("access", expires: 0),
            () => Token("access", expires: 3601),
            () => Json(new { access_token = "access", token_type = "Bearer" }),
            () => Json(new { access_token = "access", token_type = "Bearer", expires_in = "300" }),
            () => new HttpResponseMessage(HttpStatusCode.OK)
                { Content = new StringContent(new string('x', HttpJson.MaxTokenBytes + 1), Encoding.UTF8, "application/json") },
            () => Error(HttpStatusCode.Unauthorized, Secret)
        })
        {
            var candidate = Provider(Factory.From(_ => failure()), time);
            var rejected = await Assert.ThrowsAsync<SpoolCredentialException>(() => candidate.GetTokenAsync().AsTask());
            Assert.DoesNotContain(Secret, rejected.ToString());
        }

        int tokens = 0;
        int brokerCalls = 0;
        var blocked = Signal();
        var nextBlocked = Signal();
        var factory = new Factory(async (name, _, ct) =>
        {
            if (name == HttpResources.BrokerClient)
            {
                Interlocked.Increment(ref brokerCalls);
                return Receipt();
            }
            switch (Interlocked.Increment(ref tokens))
            {
                case 1:
                    return Token("previous-access", expires: 5);
                case 2:
                    return Error(HttpStatusCode.ServiceUnavailable, Secret);
                case 3:
                    blocked.SetResult();
                    break;
                case 4:
                    nextBlocked.SetResult();
                    break;
                default:
                    return Token("fresh-access");
            }
            await Task.Delay(Timeout.InfiniteTimeSpan, ct);
            throw new InvalidOperationException();
        });
        var provider = Provider(factory, time);
        Assert.Equal("previous-access", await provider.GetTokenAsync());
        time.Advance(5);
        var broker = new SpoolClient(Address, "demo", provider, factory, time);
        var failed = await Assert.ThrowsAsync<SpoolCredentialException>(() => broker.PublishAsync(Publication("stable")));
        Assert.Equal(SpoolFailureOutcome.NotSubmitted, failed.Outcome);
        await Assert.ThrowsAsync<SpoolCredentialException>(() => broker.PublishAsync(Publication("stable")));
        Assert.Equal(2, tokens);
        Assert.Equal(0, brokerCalls);

        time.Advance(2);
        using var cancel = new CancellationTokenSource();
        var canceled = provider.GetTokenAsync(cancel.Token).AsTask();
        await Await(blocked.Task);
        cancel.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Await(canceled));
        await Assert.ThrowsAsync<SpoolCredentialException>(() => provider.GetTokenAsync().AsTask());
        Assert.Equal(3, tokens);

        time.Advance(2);
        var slow = provider.GetTokenAsync().AsTask();
        await Await(nextBlocked.Task);
        time.Advance(5);
        await Assert.ThrowsAsync<SpoolCredentialException>(() => Await(slow));
        await Assert.ThrowsAsync<SpoolCredentialException>(() => provider.GetTokenAsync().AsTask());
        Assert.Equal(4, tokens);
        time.Advance(2);
        Assert.Equal("fresh-access", await provider.GetTokenAsync());
        Assert.Equal(0, brokerCalls);
    }

    private static OAuth2CredentialProvider Provider(Factory factory, TimeProvider time) =>
        new(new OAuth2Options
        {
            TokenEndpoint = new("https://issuer.example.test/token"),
            ClientId = "worker",
            ClientSecret = Secret,
            Scope = "spool:publish"
        }, factory, time);

    private static Task<string[]> Requests(ICredentialProvider provider) =>
        Task.WhenAll(Enumerable.Range(0, 20).Select(_ => provider.GetTokenAsync().AsTask()));

    private static HttpResponseMessage Token(string token, string type = "Bearer", int expires = 300) =>
        Json(new { access_token = token, token_type = type, expires_in = expires });
}
