using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Spool.Client.Protocol;

namespace Spool.Client;

public sealed class SpoolOptions
{
    public Uri BaseAddress { get; set; } = new("http://127.0.0.1:3000");
    public string Namespace { get; set; } = "demo";
}

public static class ServiceCollectionExtensions
{
    public static SpoolBuilder AddSpool(this IServiceCollection services, Action<SpoolOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);
        if (services.Any(service => service.ServiceType == typeof(ISpoolClient)))
            throw new InvalidOperationException("Spool is already registered in this service collection.");

        var options = new SpoolOptions();
        configure(options);
        var address = BrokerValue.Address(options.BaseAddress);
        var scope = BrokerValue.EntityName(options.Namespace, nameof(options.Namespace));
        HttpResources.AddClients(services);
        services.TryAddSingleton(TimeProvider.System);
        services.AddSingleton<ISpoolClient>(provider =>
            new SpoolClient(address, scope, provider.GetRequiredService<ICredentialProvider>(),
                provider.GetRequiredService<IHttpClientFactory>(), provider.GetRequiredService<TimeProvider>()));
        services.AddSingleton<MessagePublisher>();
        return new SpoolBuilder(services, address);
    }
}

public sealed class SpoolBuilder
{
    private readonly IServiceCollection _services;
    private readonly Uri _address;

    internal SpoolBuilder(IServiceCollection services, Uri address) => (_services, _address) = (services, address);

    public SpoolBuilder UseApiKey(string apiKey) => UseCredentials(new ApiKeyCredentialProvider(apiKey));

    public SpoolBuilder UseOAuth2(OAuth2Options options) => UseCredentials(provider =>
        new OAuth2CredentialProvider(options, provider.GetRequiredService<IHttpClientFactory>(),
            provider.GetRequiredService<TimeProvider>()));

    public SpoolBuilder UseCredentials(ICredentialProvider credentials)
    {
        ArgumentNullException.ThrowIfNull(credentials);
        return UseCredentials(_ => credentials);
    }

    public SpoolBuilder UseAdministration(string bootstrapToken) =>
        UseAdministration(_address, new BootstrapCredentialProvider(bootstrapToken));

    /// <summary>Registers a client using a management origin and credentials independent of the messaging client.</summary>
    public SpoolBuilder UseAdministration(Uri managementAddress, ICredentialProvider credentials)
    {
        if (_services.Any(service => service.ServiceType == typeof(ISpoolAdministrationClient)))
            throw new InvalidOperationException("A Spool administration client is already registered.");

        ArgumentNullException.ThrowIfNull(credentials);
        var address = BrokerValue.Address(managementAddress);
        _services.AddSingleton<ISpoolAdministrationClient>(provider =>
            new SpoolAdministrationClient(address, credentials,
                provider.GetRequiredService<IHttpClientFactory>(), provider.GetRequiredService<TimeProvider>()));
        return this;
    }

    public SpoolBuilder AddConsumer<TMessage, THandler>(DeliveryTarget target, Action<ConsumerOptions>? configure = null)
        where THandler : class, IMessageHandler<TMessage>
    {
        ArgumentNullException.ThrowIfNull(target);
        var options = new ConsumerOptions();
        configure?.Invoke(options);
        var selected = options.ValidatedCopy();

        _services.TryAddScoped<THandler>();
        _services.AddSingleton<IHostedService>(provider => new SpoolConsumerService<TMessage, THandler>(
            new MessageConsumer(provider.GetRequiredService<ISpoolClient>(), target, selected,
                provider.GetRequiredService<TimeProvider>(), provider.GetService<ILogger<MessageConsumer>>()),
            provider.GetRequiredService<IServiceScopeFactory>()));
        return this;
    }

    private SpoolBuilder UseCredentials(Func<IServiceProvider, ICredentialProvider> create)
    {
        if (_services.Any(service => service.ServiceType == typeof(ICredentialProvider)))
            throw new InvalidOperationException("A Spool credential provider is already registered.");

        _services.AddSingleton(create);
        return this;
    }
}

internal sealed class SpoolConsumerService<TMessage, THandler>(MessageConsumer consumer, IServiceScopeFactory scopes)
    : BackgroundService where THandler : class, IMessageHandler<TMessage>
{
    protected override Task ExecuteAsync(CancellationToken stoppingToken) =>
        consumer.RunAsync<TMessage>(async (context, token) =>
        {
            await using var scope = scopes.CreateAsyncScope();
            var handler = scope.ServiceProvider.GetRequiredService<THandler>();
            await handler.HandleAsync(context, token).ConfigureAwait(false);
        }, stoppingToken);
}
