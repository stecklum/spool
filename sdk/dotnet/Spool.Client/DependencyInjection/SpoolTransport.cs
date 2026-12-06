using Microsoft.Extensions.DependencyInjection;
using Spool.Client.Protocol;

namespace Spool.Client;

public enum SpoolTransport
{
    Http,
    Amqp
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
            _ => throw new ArgumentException("Select the Http or Amqp transport.")
        };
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

    internal SpoolClient HttpClient(IServiceProvider services, ICredentialProvider credential) =>
        new(ControlAddress ?? Address, Namespace, credential, services.GetRequiredService<IHttpClientFactory>(),
            services.GetRequiredService<TimeProvider>());
}

internal interface IAmqpSdkTransport
{
    IAmqpSdkPublisher CreatePublisher(SpoolTransportSettings settings, ICredentialProvider credential, IServiceProvider services);

    Task RunConsumerAsync<T>(SpoolTransportSettings settings, ICredentialProvider credential, DeliveryTarget target,
        ConsumerOptions options, IServiceProvider services, Func<MessageContext<T>, CancellationToken, Task> handler,
        CancellationToken stoppingToken);
}

internal interface IAmqpSdkPublisher : IAsyncDisposable
{
    Task<PublishReceipt> PublishAsync(PublishMessage message, CancellationToken cancellationToken);
}
