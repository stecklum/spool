using System.Net;
using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Spool.Client;

if (args is not (["publish"] or ["publish", _] or ["publish", "--binary", _]
    or ["consume"] or ["consume", "--leave-leased"] or ["worker"] or ["worker", "--slow"] or ["worker", "--fail-first"]))
{
    Console.Error.WriteLine("Usage: Spool.Demo publish [job-id] | publish --binary [job-id] | consume [--leave-leased] | worker [--slow|--fail-first]");
    return 2;
}

try
{
    var address = BrokerAddress();
    var credential = Credential();
    const string ns = "demo";
    var queue = DeliveryTarget.Queue("jobs");
    if (args[0] == "worker")
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Services.Configure<HostOptions>(options => options.ShutdownTimeout = TimeSpan.FromSeconds(60));
        builder.Services.AddSingleton(new DemoWorkerOptions(args.Contains("--slow"), args.Contains("--fail-first")));
        builder.Services.AddSpool(options =>
        {
            options.BaseAddress = address;
            options.Namespace = ns;
        }).UseCredentials(credential).AddConsumer<DemoJob, DemoHandler>(queue);
        using var host = builder.Build();
        await host.RunAsync();
        return 0;
    }

    using var stop = new CancellationTokenSource();
    ConsoleCancelEventHandler onCancel = (_, e) =>
    {
        e.Cancel = true;
        stop.Cancel();
    };
    Console.CancelKeyPress += onCancel;
    try
    {
        var client = new SpoolClient(address, ns, credential);
        if (args[0] == "publish")
        {
            bool binary = args.Contains("--binary");
            var jobId = args.Length > (binary ? 2 : 1) ? args[^1] : binary ? "job-binary" : "job-123";
            var publisher = new MessagePublisher(client);
            var options = new PublishOptions { DeduplicationKey = jobId, TimeToLive = TimeSpan.FromMinutes(5) };
            var receipt = binary
                ? await publisher.PublishAsync(PublishTarget.Queue("jobs"), "jobs.requested", "application/octet-stream",
                    new byte[] { 0, 1, 255, 128 }, options, stop.Token)
                : await publisher.PublishJsonAsync(PublishTarget.Queue("jobs"), "jobs.requested",
                    new DemoJob(jobId, "generate-report"), options, stop.Token);
            Console.WriteLine($"Published message {receipt.MessageId}: {receipt.Outcome.ToString().ToLowerInvariant()}");
            Console.WriteLine($"Accepted at {receipt.AcceptedAt.ToUnixTimeMilliseconds()} Unix ms, {receipt.DeliveryCount} delivery.");
        }
        else
        {
            var batch = await client.ReceiveAsync(queue, new ReceiveOptions { Wait = TimeSpan.FromSeconds(10) }, stop.Token);
            if (batch.Count == 0)
                Console.WriteLine("No delivery available.");
            foreach (var delivery in batch)
            {
                Console.WriteLine($"Processing delivery {delivery.DeliveryId}, attempt {delivery.AttemptCount}");
                Console.WriteLine(delivery.Message.ContentType == "application/octet-stream"
                    ? Convert.ToHexString(delivery.Message.Payload.Span)
                    : Encoding.UTF8.GetString(delivery.Message.Payload.Span));
                if (args.Contains("--leave-leased"))
                {
                    Console.WriteLine("Exiting before Complete to demonstrate lease recovery.");
                    continue;
                }
                await client.CompleteAsync(delivery.Lease, stop.Token);
                Console.WriteLine($"Completed delivery {delivery.DeliveryId}.");
            }
        }
    }
    finally
    {
        Console.CancelKeyPress -= onCancel;
    }
    return 0;
}
catch (Exception error) when (error is SpoolException or OperationCanceledException or ArgumentException or InvalidOperationException)
{
    Console.Error.WriteLine(error.Message);
    return 1;
}

static Uri BrokerAddress()
{
    if (Environment.GetEnvironmentVariable("SPOOL_CLIENT_BASE_ADDRESS") is { } address)
        return Uri.TryCreate(address, UriKind.Absolute, out var uri)
            ? uri : throw new InvalidOperationException("SPOOL_CLIENT_BASE_ADDRESS must be an absolute URI.");
    var bindAddress = Environment.GetEnvironmentVariable("SPOOL_BIND_ADDR") ?? "127.0.0.1:3000";
    if (!IPEndPoint.TryParse(bindAddress, out var endpoint) || !IPAddress.IsLoopback(endpoint.Address))
        throw new InvalidOperationException("SPOOL_BIND_ADDR must specify a loopback address and port.");
    return new UriBuilder("http", endpoint.Address.ToString(), endpoint.Port).Uri;
}

static ICredentialProvider Credential()
{
    if (Environment.GetEnvironmentVariable("SPOOL_CLIENT_ACCESS_TOKEN") is { } accessToken)
        return new SuppliedAccessToken(accessToken);
    if (Environment.GetEnvironmentVariable("SPOOL_CLIENT_OAUTH2_TOKEN_ENDPOINT") is { } endpoint)
    {
        if (!Uri.TryCreate(endpoint, UriKind.Absolute, out var tokenEndpoint)
            || Environment.GetEnvironmentVariable("SPOOL_CLIENT_OAUTH2_CLIENT_ID") is not { } id
            || Environment.GetEnvironmentVariable("SPOOL_CLIENT_OAUTH2_CLIENT_SECRET") is not { } secret)
            throw new InvalidOperationException("Set an OAuth2 token endpoint, client ID and client secret.");
        return new OAuth2CredentialProvider(new OAuth2Options
        {
            TokenEndpoint = tokenEndpoint,
            ClientId = id,
            ClientSecret = secret,
            Scope = Environment.GetEnvironmentVariable("SPOOL_CLIENT_OAUTH2_SCOPE")
        });
    }
    if (Environment.GetEnvironmentVariable("SPOOL_CLIENT_API_KEY") is { } apiKey)
        return new ApiKeyCredentialProvider(apiKey);
    if (Environment.GetEnvironmentVariable("SPOOL_API_TOKEN") is { } bootstrap)
        return new BootstrapCredentialProvider(bootstrap);
    throw new InvalidOperationException("Configure a SPOOL credential before running the demo.");
}

internal sealed class SuppliedAccessToken(string token) : ICredentialProvider
{
    public ValueTask<string> GetTokenAsync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return ValueTask.FromResult(token);
    }
}

internal sealed record DemoJob(string JobId, string Operation);
internal sealed record DemoWorkerOptions(bool Slow, bool FailFirst);

internal sealed class DemoHandler(DemoWorkerOptions options) : IMessageHandler<DemoJob>
{
    public async Task HandleAsync(MessageContext<DemoJob> context, CancellationToken cancellationToken)
    {
        Console.WriteLine($"Processing delivery {context.DeliveryId}, attempt {context.AttemptCount}.");
        if (options.FailFirst && context.AttemptCount == 1)
            throw new InvalidOperationException("Simulated handler failure.");
        if (options.Slow)
            await Task.Delay(TimeSpan.FromSeconds(70), cancellationToken);
        Console.WriteLine($"Handled delivery {context.DeliveryId} for job {context.Payload.JobId}.");
    }
}
