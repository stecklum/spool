using Spool.Client.Protocol;

namespace Spool.Client;

public enum SpoolTransport
{
    Http,
    Amqp,
    AmqpWebSockets
}

public sealed class SpoolOptions
{
    public Uri BaseAddress { get; set; } = new("http://127.0.0.1:3000");
    public string Namespace { get; set; } = "demo";
    public SpoolTransport Transport { get; set; } = SpoolTransport.Http;
    public Uri? AmqpControlAddress { get; set; }
}

internal sealed record SpoolTransportSettings(SpoolTransport Transport, Uri Address, string Namespace, Uri? ControlAddress)
{
    internal static SpoolTransportSettings Validate(SpoolOptions options)
    {
        var scope = BrokerValue.EntityName(options.Namespace, nameof(options.Namespace));
        var address = options.BaseAddress;
        return options.Transport switch
        {
            SpoolTransport.Http when options.AmqpControlAddress is null =>
                new(SpoolTransport.Http, BrokerValue.Address(address), scope, null),
            SpoolTransport.Http => throw new ArgumentException("AmqpControlAddress applies to AMQP only."),
            SpoolTransport.Amqp when options.AmqpControlAddress is { } control =>
                new(SpoolTransport.Amqp, ValidateAmqpOrigin(address), scope, BrokerValue.Address(control)),
            SpoolTransport.Amqp => throw new ArgumentException("Specify AmqpControlAddress for AMQP receipts and settlement."),
            SpoolTransport.AmqpWebSockets when options.AmqpControlAddress is null =>
                WebSocketSettings(address, scope),
            SpoolTransport.AmqpWebSockets => throw new ArgumentException(
                "Omit AmqpControlAddress for AmqpWebSockets. The control endpoint uses the same host and port over HTTPS."),
            _ => throw new ArgumentException("Select the Http, Amqp or AmqpWebSockets transport.")
        };
    }

    private static SpoolTransportSettings WebSocketSettings(Uri address, string scope)
    {
        ValidateWebSocketAddress(address);
        var control = new UriBuilder(address) { Scheme = Uri.UriSchemeHttps, Path = "/" }.Uri;
        return new(SpoolTransport.AmqpWebSockets, address, scope, BrokerValue.Address(control));
    }

    internal static Uri ValidateWebSocketAddress(Uri address)
    {
        ArgumentNullException.ThrowIfNull(address);
        var parts = address.OriginalString.Split('/', 4);
        if (!address.IsAbsoluteUri || address.Scheme != "wss" || string.IsNullOrEmpty(address.Host)
            || address.UserInfo.Length != 0 || address.Port == 0 || address.AbsolutePath != "/amqp"
            || address.Query.Length != 0 || address.Fragment.Length != 0 || !address.IsWellFormedOriginalString()
            || parts.Length != 4 || parts[2].Contains('@') || parts[3] != "amqp")
            throw new ArgumentException("Use wss://host[:port]/amqp without credentials, query or fragment.", nameof(address));
        return address;
    }

    internal static Uri ValidateAmqpOrigin(Uri address)
    {
        ArgumentNullException.ThrowIfNull(address);
        if (!address.IsAbsoluteUri || address.Scheme != "amqps" || string.IsNullOrEmpty(address.Host)
            || address.UserInfo.Length != 0 || address.AbsolutePath != "/" || address.Query.Length != 0
            || address.Fragment.Length != 0 || address.Port == 0)
            throw new ArgumentException("Use an amqps origin without credentials, path, query or fragment.", nameof(address));
        return address;
    }

    internal ConsumerOptions ConfigureConsumer(Action<ConsumerOptions>? configure)
    {
        if (Transport == SpoolTransport.Http)
        {
            var http = new ConsumerOptions();
            configure?.Invoke(http);
            return http.ValidatedCopy();
        }

        var processingLimit = TimeSpan.FromSeconds(25);
        var amqp = new ConsumerOptions
        {
            MaxConcurrency = 1,
            MaxProcessingDuration = processingLimit,
            LeaseRenewalInterval = TimeSpan.Zero
        };
        var defaultPollWait = amqp.LongPollWait;
        configure?.Invoke(amqp);
        if (amqp.MaxConcurrency != 1 || amqp.MaxProcessingDuration > processingLimit
            || amqp.LeaseRenewalInterval != TimeSpan.Zero || amqp.LongPollWait != defaultPollWait
            || amqp.SettlementBuffer > TimeSpan.FromSeconds(4))
            throw new ArgumentException("AMQP requires one delivery per consumer, at most 25 seconds of processing, "
                + "a settlement buffer of at most 4 seconds, no lease renewal, and no HTTP poll override.", nameof(configure));
        return amqp.ValidatedCopy(renewal: false);
    }
}
