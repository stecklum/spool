using System.Net;
using System.Text.Json;

using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Hosting;

using Spool.Client;

try
{
    if (args is ["--collector"])
    {
        await RunLocalCollectorAsync();
        return 0;
    }

    var options = BenchmarkOptions.Parse(args);
    var producerKey = RequiredSecret("SPOOL_BENCH_PRODUCER_API_KEY");
    var consumerKey = RequiredSecret("SPOOL_BENCH_CONSUMER_API_KEY");
    if (producerKey == consumerKey)
        throw new ArgumentException("The benchmark needs separate producer and consumer credentials.");

    var producer = new SpoolClient(options.Address, options.Namespace, new ApiKeyCredentialProvider(producerKey));
    var consumer = new SpoolClient(options.Address, options.Namespace, new ApiKeyCredentialProvider(consumerKey));
    var result = await new SdkBenchmark(options, producer, consumer).RunAsync();
    Console.WriteLine("SPOOL_BENCH " + JsonSerializer.Serialize(result, new JsonSerializerOptions(JsonSerializerDefaults.Web)));
    return 0;
}
catch (Exception error) when (error is SpoolException or ArgumentException or InvalidOperationException
    or OperationCanceledException or FormatException or OverflowException)
{
    Console.Error.WriteLine($"Benchmark failed: {error.Message}");
    return 1;
}

static string RequiredSecret(string name) =>
    Environment.GetEnvironmentVariable(name) ?? throw new ArgumentException($"Set {name}.");

static async Task RunLocalCollectorAsync()
{
    // Same local OTLP response as the SDK process-integration test.
    var builder = WebApplication.CreateSlimBuilder();
    builder.Logging.ClearProviders();
    builder.WebHost.ConfigureKestrel(server =>
        server.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http2));
    await using var collector = builder.Build();
    collector.MapPost("/{**method}", async (HttpContext context) =>
    {
        await context.Request.Body.CopyToAsync(Stream.Null, context.RequestAborted);
        context.Response.ContentType = "application/grpc";
        await context.Response.Body.WriteAsync(new byte[5], context.RequestAborted);
        context.Response.AppendTrailer("grpc-status", "0");
    });
    await collector.StartAsync();
    Console.WriteLine("SPOOL_COLLECTOR " + collector.Urls.Single());
    await collector.WaitForShutdownAsync();
}

internal sealed record BenchmarkOptions(Uri Address, string Namespace, string Queue, int PayloadBytes,
    int Producers, int Consumers, int BatchSize, int DurationSeconds, int DrainSeconds, string SettlementMode)
{
    internal static BenchmarkOptions Parse(string[] arguments)
    {
        var values = new Dictionary<string, string>(StringComparer.Ordinal);
        if (arguments.Length % 2 != 0)
            throw new ArgumentException("Use --name value for benchmark options.");
        for (int i = 0; i < arguments.Length; i += 2)
            if (!values.TryAdd(arguments[i], arguments[i + 1]))
                throw new ArgumentException("A benchmark option was supplied more than once.");

        var options = new BenchmarkOptions(new Uri(Get("--address", "http://127.0.0.1:3000"), UriKind.Absolute),
            Get("--namespace", "benchmark"), Get("--queue", "jobs"),
            Number("--payload-bytes", 1024, 1, 256 * 1024), Number("--producers", 1, 1, 8),
            Number("--consumers", 1, 1, 2), Number("--batch", 16, 1, 16),
            Number("--seconds", 30, 1, 300), Number("--drain-seconds", 45, 1, 120),
            Get("--settlement-mode", "single"));
        if (options.SettlementMode is not ("single" or "batch"))
            throw new ArgumentException("--settlement-mode must be single or batch.");
        if (values.Count > 0)
            throw new ArgumentException("An unknown benchmark option was supplied.");
        return options;

        string Get(string key, string fallback) => values.Remove(key, out var value) ? value : fallback;

        int Number(string key, int fallback, int min, int max)
        {
            if (!values.Remove(key, out var text))
                return fallback;
            if (!int.TryParse(text, out int value) || value < min || value > max)
                throw new ArgumentException($"{key} must be between {min} and {max}.");
            return value;
        }
    }
}
