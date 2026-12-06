using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Spool.Client;
using Spool.Client.Amqp;

string profile = args.FirstOrDefault() ?? "http";
if (profile is not ("http" or "amqp"))
    throw new ArgumentException("Choose the http or amqp profile.");

var builder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings
{
    ContentRootPath = AppContext.BaseDirectory
});
builder.Configuration.AddJsonFile($"appsettings.{profile}.json").AddEnvironmentVariables();

var settings = builder.Configuration.GetSection("Spool");
string Require(string key) => settings[key] ?? throw new InvalidOperationException($"Set Spool__{key}.");
builder.Services.AddSpoolAmqp();
builder.Services.AddSpool(settings)
    .UsePublisherApiKey(Require("PublisherApiKey"))
    .UseConsumerApiKey("jobs", Require("WorkerApiKey"))
    .AddConsumer<Job, JobHandler>(DeliveryTarget.Queue("jobs"), options => options.CredentialName = "jobs");

var host = builder.Build();
await using var disposal = (IAsyncDisposable)host;
var lifetime = host.Services.GetRequiredService<IHostApplicationLifetime>();
await host.StartAsync();
try
{
    var publisher = host.Services.GetRequiredService<MessagePublisher>();
    var job = new Job(Guid.NewGuid());
    var receipt = await publisher.PublishJsonAsync(PublishTarget.Queue("jobs"), "jobs.requested", job,
        new PublishOptions { DeduplicationKey = job.Id.ToString("D") }, lifetime.ApplicationStopping);
    Console.WriteLine($"{receipt.Outcome} message {receipt.MessageId} with {receipt.DeliveryCount} delivery");
    await host.WaitForShutdownAsync();
}
catch
{
    await host.StopAsync();
    throw;
}

internal sealed record Job(Guid Id);
internal sealed class JobHandler(ILogger<JobHandler> logger) : IMessageHandler<Job>
{
    public Task HandleAsync(MessageContext<Job> context, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        logger.LogInformation("Handled demo job {JobId} on attempt {Attempt}", context.Payload.Id, context.AttemptCount);
        return Task.CompletedTask;
    }
}
