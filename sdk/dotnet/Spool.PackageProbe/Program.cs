using System.Net;
using Spool.Client;

try
{
    using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
    var token = timeout.Token;
    var address = new Uri(Required("SPOOL_PACKAGE_PROBE_URL"));
    var apiKey = Environment.GetEnvironmentVariable("SPOOL_PACKAGE_PROBE_API_KEY");
    var bootstrapToken = Environment.GetEnvironmentVariable("SPOOL_PACKAGE_PROBE_BOOTSTRAP_TOKEN");
    Require((apiKey is null) != (bootstrapToken is null), "Configure exactly one probe credential.");

    var runId = Guid.NewGuid().ToString("N");
    ICredentialProvider credential;
    string namespaceName;
    string queueName;
    if (bootstrapToken is not null)
    {
        var bootstrap = new BootstrapCredentialProvider(bootstrapToken);
        var admin = new SpoolAdministrationClient(address, bootstrap);
        namespaceName = $"package-probe-{runId[..16]}";
        queueName = "jobs";
        await admin.CreateNamespaceAsync(namespaceName, token);
        await admin.CreateQueueAsync(namespaceName, queueName, token);
        credential = bootstrap;
    }
    else
    {
        namespaceName = Required("SPOOL_PACKAGE_PROBE_NAMESPACE");
        queueName = Required("SPOOL_PACKAGE_PROBE_QUEUE");
        credential = new ApiKeyCredentialProvider(apiKey!);
    }

    var client = new SpoolClient(address, namespaceName, credential);
    var publisher = new MessagePublisher(client);
    var publishTarget = PublishTarget.Queue(queueName);
    var deliveryTarget = DeliveryTarget.Queue(queueName);
    var options = new PublishOptions { DeduplicationKey = runId };
    var payload = "package-probe"u8.ToArray();

    var created = await publisher.PublishAsync(publishTarget, "probe", "text/plain", payload, options, token);
    Require(created.Outcome == PublishOutcome.Created && created.DeliveryCount == 1, "Expected one new delivery.");
    var repeated = await publisher.PublishAsync(publishTarget, "probe", "text/plain", payload, options, token);
    Require(repeated == created with { Outcome = PublishOutcome.Existing }, "Expected the original publish receipt.");
    Console.WriteLine("Publish returned Created, then Existing for the same deduplication key.");

    try
    {
        await publisher.PublishAsync(publishTarget, "probe", "text/plain", "different"u8.ToArray(), options, token);
        throw new InvalidOperationException("Expected the broker to reject a conflicting publish.");
    }
    catch (SpoolDeduplicationConflictException error) when (
        error.StatusCode == HttpStatusCode.Conflict && error.ErrorCode == "deduplication_conflict"
        && error.Outcome == SpoolFailureOutcome.Rejected)
    {
        Console.WriteLine("A changed payload under the same key returned the typed 409 deduplication conflict.");
    }

    var deliveries = await client.ReceiveAsync(deliveryTarget, new ReceiveOptions { Wait = TimeSpan.FromSeconds(5) }, token);
    Require(deliveries.Count == 1 && deliveries[0].Message.MessageId == created.MessageId
        && deliveries[0].Message.Payload.Span.SequenceEqual(payload), "Expected the published message and its original payload.");
    await client.CompleteAsync(deliveries[0].Lease, token);
    Require((await client.ReceiveAsync(deliveryTarget, new ReceiveOptions(), token)).Count == 0,
        "Expected an empty queue after Complete.");
    Console.WriteLine("Receive returned the expected message, Complete succeeded, and the queue is empty.");
    return 0;
}
catch (Exception error) when (error is SpoolException or OperationCanceledException or InvalidOperationException)
{
    Console.Error.WriteLine($"Package probe failed. {error.Message}");
    return 1;
}
catch (Exception error) when (error is ArgumentException or FormatException)
{
    Console.Error.WriteLine("Package probe configuration is invalid.");
    return 2;
}

static string Required(string name) => Environment.GetEnvironmentVariable(name)
    ?? throw new InvalidOperationException($"Set {name} before running the probe.");

static void Require(bool condition, string message)
{
    if (!condition)
        throw new InvalidOperationException(message);
}
