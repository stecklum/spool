using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Text;
using System.Text.Json;

if (args is not (["publish"] or ["publish", _] or ["consume"] or ["consume", "--leave-leased"]))
{
    Console.Error.WriteLine("Usage: Spool.Demo publish [job-id] | consume [--leave-leased]");
    return 2;
}

try
{
    var token = Environment.GetEnvironmentVariable("SPOOL_CLIENT_ACCESS_TOKEN")
        ?? Environment.GetEnvironmentVariable("SPOOL_CLIENT_API_KEY")
        ?? Environment.GetEnvironmentVariable("SPOOL_API_TOKEN");
    if (string.IsNullOrWhiteSpace(token))
    {
        throw new InvalidOperationException("Set SPOOL_CLIENT_ACCESS_TOKEN, SPOOL_CLIENT_API_KEY or SPOOL_API_TOKEN to a valid credential.");
    }

    var bindAddress = Environment.GetEnvironmentVariable("SPOOL_BIND_ADDR") ?? "127.0.0.1:3000";
    if (!IPEndPoint.TryParse(bindAddress, out var endpoint) || !IPAddress.IsLoopback(endpoint.Address))
    {
        throw new InvalidOperationException("SPOOL_BIND_ADDR must specify a loopback address and port.");
    }

    using var client = new HttpClient(new SocketsHttpHandler
    {
        UseProxy = false,
        AllowAutoRedirect = false
    })
    {
        BaseAddress = new UriBuilder("http", endpoint.Address.ToString(), endpoint.Port).Uri,
        Timeout = TimeSpan.FromSeconds(60)
    };
    client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token);

    if (args[0] == "publish")
    {
        await Publish(client, args.Length == 2 ? args[1] : "job-123");
    }
    else
    {
        await Consume(client, leaveLeased: args.Length == 2);
    }
    return 0;
}
catch (Exception error) when (error is HttpRequestException or TaskCanceledException
    or JsonException or InvalidOperationException or FormatException)
{
    Console.Error.WriteLine(error.Message);
    return 1;
}

static async Task Publish(HttpClient client, string jobId)
{
    var payload = JsonSerializer.SerializeToUtf8Bytes(new { jobId, operation = "generate-report" });
    using var response = await client.PostAsJsonAsync("v1/namespaces/demo/publish", new
    {
        target = new { kind = "queue", name = "jobs" },
        subject = "jobs.requested",
        contentType = "application/json",
        payloadBase64 = Convert.ToBase64String(payload),
        deduplicationKey = jobId,
        ttlMs = 300_000
    });

    await EnsureSuccess(response);
    var receipt = await ReadJson<PublishReceipt>(response);
    Console.WriteLine($"Published message {receipt.MessageId}: {receipt.Outcome}");
    Console.WriteLine($"Accepted at {receipt.AcceptedAtUnixMs} Unix ms, {receipt.DeliveryCount} delivery.");
}

static async Task Consume(HttpClient client, bool leaveLeased)
{
    using var response = await client.PostAsJsonAsync("v1/namespaces/demo/receive", new
    {
        target = new { kind = "queue", name = "jobs" },
        limit = 1,
        waitMs = 10_000
    });
    await EnsureSuccess(response);
    var batch = await ReadJson<ReceiveResponse>(response);
    if (batch.Deliveries.Count == 0)
    {
        Console.WriteLine("No delivery available.");
    }

    foreach (var delivery in batch.Deliveries)
    {
        var payload = Convert.FromBase64String(delivery.Message.PayloadBase64);
        Console.WriteLine($"Processing delivery {delivery.DeliveryId}, attempt {delivery.AttemptCount}");
        Console.WriteLine(Encoding.UTF8.GetString(payload));

        if (leaveLeased)
        {
            Console.WriteLine("Exiting before Complete to demonstrate lease recovery.");
            continue;
        }

        using var completed = await client.PostAsJsonAsync(
            $"v1/namespaces/demo/deliveries/{delivery.DeliveryId}/complete",
            new { leaseToken = delivery.Lease.Token });
        if (!completed.IsSuccessStatusCode)
        {
            var error = await ReadJson<BrokerError>(completed);
            if (completed.StatusCode == HttpStatusCode.Conflict && error.Code == "lease_lost")
            {
                Console.WriteLine("Delivery lease lost.");
                continue;
            }
            throw BrokerFailure(completed, error);
        }

        Console.WriteLine($"Completed delivery {delivery.DeliveryId}.");
    }
}

static async Task<T> ReadJson<T>(HttpResponseMessage response) where T : class =>
    await response.Content.ReadFromJsonAsync<T>()
        ?? throw new InvalidOperationException("The broker returned an empty JSON response.");

static async Task EnsureSuccess(HttpResponseMessage response)
{
    if (!response.IsSuccessStatusCode)
    {
        throw BrokerFailure(response, await ReadJson<BrokerError>(response));
    }
}

static InvalidOperationException BrokerFailure(HttpResponseMessage response, BrokerError error) =>
    new($"Broker returned HTTP {(int)response.StatusCode} ({error.Code}).");

record PublishReceipt(string Outcome, string MessageId, long AcceptedAtUnixMs, int DeliveryCount);
record ReceiveResponse(List<LeasedDelivery> Deliveries);
record LeasedDelivery(string DeliveryId, long AttemptCount, LeaseInfo Lease, MessageInfo Message);
record LeaseInfo(string Token, long ExpiresAtUnixMs);
record MessageInfo(string MessageId, string Subject, string ContentType, string PayloadBase64);
record BrokerError(string Code);
