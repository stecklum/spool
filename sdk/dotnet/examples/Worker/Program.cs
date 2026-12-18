using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Spool.Client;

string profile = args.FirstOrDefault() ?? "http";
if (profile is not ("http" or "amqp" or "wss"))
    throw new ArgumentException("Choose the http, amqp or wss profile.");

var builder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings
{
    ContentRootPath = AppContext.BaseDirectory
});
builder.Configuration.AddJsonFile($"appsettings.{profile}.json").AddEnvironmentVariables();

var demo = new DemoJob(Guid.NewGuid());
builder.Services.AddSingleton(demo);
builder.Services.AddSpool(builder.Configuration.GetSection("Spool"))
    .AddConsumer<Job, JobHandler>(DeliveryTarget.Queue("jobs"), options => options.CredentialName = "jobs");

var host = builder.Build();
await using var disposal = (IAsyncDisposable)host;
await host.StartAsync();
try
{
    var publisher = host.Services.GetRequiredService<MessagePublisher>();
    var receipt = await publisher.PublishJsonAsync(PublishTarget.Queue("jobs"), "jobs.requested", new Job(demo.Id),
        new PublishOptions { DeduplicationKey = demo.Id.ToString("D") });
    Console.WriteLine($"{receipt.Outcome} message {receipt.MessageId} with {receipt.DeliveryCount} delivery");
    var messageId = await demo.Handled.Task.WaitAsync(TimeSpan.FromSeconds(20));
    if (messageId != receipt.MessageId)
        throw new InvalidOperationException("The handler saw a different message ID.");
    Console.WriteLine($"Handled message {messageId}");
}
finally
{
    await host.StopAsync();
}

internal sealed record Job(Guid Id);
internal sealed record DemoJob(Guid Id)
{
    internal TaskCompletionSource<string> Handled { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
}

internal sealed class JobHandler(DemoJob demo) : IMessageHandler<Job>
{
    public Task HandleAsync(MessageContext<Job> context, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (context.Payload.Id == demo.Id)
            demo.Handled.TrySetResult(context.MessageId);
        return Task.CompletedTask;
    }
}
