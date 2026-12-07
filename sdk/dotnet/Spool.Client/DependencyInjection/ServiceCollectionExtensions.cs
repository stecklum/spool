using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Spool.Client.Amqp;
using Spool.Client.Protocol;

namespace Spool.Client;

public sealed class SpoolOptions
{
    public Uri BaseAddress { get; set; } = new("http://127.0.0.1:3000");
    public string Namespace { get; set; } = "demo";
    public SpoolTransport Transport { get; set; } = SpoolTransport.Http;
    public Uri? AmqpControlAddress { get; set; }
}

public static class ServiceCollectionExtensions
{
    public static SpoolBuilder AddSpool(this IServiceCollection services, IConfiguration configuration)
    {
        ArgumentNullException.ThrowIfNull(configuration);
        var builder = services.AddSpool(options =>
        {
            options.Transport = configuration["Transport"]?.ToLowerInvariant() switch
            {
                null or "http" => SpoolTransport.Http,
                "amqp" => SpoolTransport.Amqp,
                _ => throw new ArgumentException("Spool:Transport must be Http or Amqp.")
            };
            if (configuration["BaseAddress"] is { } address)
                options.BaseAddress = ParseOrigin(address, "BaseAddress");
            else if (options.Transport == SpoolTransport.Amqp)
                throw new ArgumentException("Set Spool:BaseAddress to the AMQPS origin.");
            if (configuration["AmqpControlAddress"] is { } control)
                options.AmqpControlAddress = ParseOrigin(control, "AmqpControlAddress");
            if (configuration["Namespace"] is { } scope)
                options.Namespace = scope;
        });
        if (configuration["ApiKey"] is { } defaultKey)
            builder.UseApiKey(defaultKey);
        if (configuration["PublisherApiKey"] is { } publisherKey)
            builder.UsePublisherApiKey(publisherKey);
        foreach (var worker in configuration.GetSection("WorkerApiKeys").GetChildren())
            builder.UseConsumerApiKey(worker.Key, worker.Value
                ?? throw new ArgumentException("Each Spool:WorkerApiKeys entry must be an API key."));
        return builder;
    }

    private static Uri ParseOrigin(string value, string setting) =>
        Uri.TryCreate(value, UriKind.Absolute, out var address) ? address
            : throw new ArgumentException($"Spool:{setting} must be an absolute origin.");

    public static SpoolBuilder AddSpool(this IServiceCollection services, Action<SpoolOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);
        if (services.Any(service => service.ServiceType == typeof(MessagePublisher)
            || service.ServiceType == typeof(ISpoolClient)))
            throw new InvalidOperationException("Spool is already registered in this service collection.");

        var options = new SpoolOptions();
        configure(options);
        var settings = SpoolTransportSettings.Validate(options);
        HttpResources.AddClients(services);
        services.TryAddSingleton(TimeProvider.System);
        if (settings.Transport == SpoolTransport.Http)
        {
            services.AddSingleton<ISpoolClient>(provider =>
                settings.HttpClient(provider, SpoolBuilder.PublisherCredential(provider)));
            services.AddSingleton(provider => new MessagePublisher(provider.GetRequiredService<ISpoolClient>()));
        }
        else
        {
            services.TryAddSingleton<AmqpTransport>(_ => new());
            services.AddSingleton(provider => provider.GetRequiredService<AmqpTransport>()
                .CreatePublisher(settings, SpoolBuilder.PublisherCredential(provider), provider));
            services.AddSingleton(provider =>
            {
                var publisher = provider.GetRequiredService<AmqpPublisher>();
                return new MessagePublisher(publisher.PublishAsync, publisher.RecoverReceiptAsync);
            });
        }
        return new SpoolBuilder(services, settings);
    }
}

public sealed class SpoolBuilder
{
    private static readonly object PublisherKey = new();
    private readonly IServiceCollection _services;
    private readonly SpoolTransportSettings _settings;

    internal SpoolBuilder(IServiceCollection services, SpoolTransportSettings settings) =>
        (_services, _settings) = (services, settings);

    public SpoolBuilder UseApiKey(string apiKey) => UseCredentials(new ApiKeyCredentialProvider(apiKey));

    public SpoolBuilder UseOAuth2(OAuth2Options options) => UseCredentials(provider =>
        new OAuth2CredentialProvider(options, provider.GetRequiredService<IHttpClientFactory>(),
            provider.GetRequiredService<TimeProvider>()));

    public SpoolBuilder UseCredentials(ICredentialProvider credentials)
    {
        ArgumentNullException.ThrowIfNull(credentials);
        return UseCredentials(_ => credentials);
    }

    public SpoolBuilder UsePublisherApiKey(string apiKey) => UsePublisherCredentials(new ApiKeyCredentialProvider(apiKey));

    public SpoolBuilder UsePublisherCredentials(ICredentialProvider credentials) =>
        UseRoleCredentials(PublisherKey, credentials);

    public SpoolBuilder UseConsumerApiKey(string name, string apiKey) =>
        UseConsumerCredentials(name, new ApiKeyCredentialProvider(apiKey));

    public SpoolBuilder UseConsumerCredentials(string name, ICredentialProvider credentials)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        return UseRoleCredentials(name, credentials);
    }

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
        var http = _settings.Transport == SpoolTransport.Http;
        var options = http ? new ConsumerOptions() : new()
        {
            MaxConcurrency = 1,
            MaxProcessingDuration = TimeSpan.FromSeconds(25),
            LeaseRenewalInterval = TimeSpan.Zero
        };
        configure?.Invoke(options);
        if (!http && (options.MaxConcurrency != 1 || options.MaxProcessingDuration > TimeSpan.FromSeconds(25)
            || options.LeaseRenewalInterval != TimeSpan.Zero || options.LongPollWait != TimeSpan.FromSeconds(10)
            || options.SettlementBuffer > TimeSpan.FromSeconds(4)))
            throw new ArgumentException("AMQP requires one delivery per consumer, at most 25 seconds of processing, "
                + "a settlement buffer of at most 4 seconds, no lease renewal, and no HTTP poll override.", nameof(configure));
        var selected = options.ValidatedCopy(renewal: http);
        if (selected.CredentialName is { } name && !_services.Any(service =>
            service.ServiceType == typeof(ICredentialProvider) && Equals(service.ServiceKey, name)))
            throw new InvalidOperationException("Register the named Spool worker credential before adding its consumer.");

        _services.TryAddScoped<THandler>();
        _services.AddSingleton<IHostedService>(provider => new SpoolConsumerService<TMessage, THandler>(
            (handler, token) => RunConsumerAsync(provider, target, selected, handler, token),
            provider.GetRequiredService<IServiceScopeFactory>()));
        return this;
    }

    private Task RunConsumerAsync<T>(IServiceProvider provider, DeliveryTarget target, ConsumerOptions options,
        Func<MessageContext<T>, CancellationToken, Task> handler, CancellationToken stoppingToken)
    {
        if (_settings.Transport == SpoolTransport.Amqp)
            return provider.GetRequiredService<AmqpTransport>().RunConsumerAsync(_settings,
                WorkerCredential(provider, options), target, options, provider, handler, stoppingToken);

        var client = options.CredentialName is null && provider.GetKeyedService<ICredentialProvider>(PublisherKey) is null
            ? provider.GetRequiredService<ISpoolClient>()
            : _settings.HttpClient(provider, WorkerCredential(provider, options));
        var consumer = new MessageConsumer(client, target, options,
            provider.GetRequiredService<TimeProvider>(), provider.GetService<ILogger<MessageConsumer>>());
        return consumer.RunAsync(handler, stoppingToken);
    }

    private static ICredentialProvider WorkerCredential(IServiceProvider provider, ConsumerOptions options) =>
        options.CredentialName is { } name ? provider.GetRequiredKeyedService<ICredentialProvider>(name)
            : provider.GetRequiredService<ICredentialProvider>();

    internal static ICredentialProvider PublisherCredential(IServiceProvider provider) =>
        provider.GetKeyedService<ICredentialProvider>(PublisherKey) ?? provider.GetRequiredService<ICredentialProvider>();

    private SpoolBuilder UseRoleCredentials(object key, ICredentialProvider credentials)
    {
        ArgumentNullException.ThrowIfNull(credentials);
        if (_services.Any(service => service.ServiceType == typeof(ICredentialProvider) && Equals(service.ServiceKey, key)))
            throw new InvalidOperationException("A credential provider for this Spool role is already registered.");

        _services.AddKeyedSingleton(key, credentials);
        return this;
    }

    private SpoolBuilder UseCredentials(Func<IServiceProvider, ICredentialProvider> create)
    {
        if (_services.Any(service => service.ServiceType == typeof(ICredentialProvider) && !service.IsKeyedService))
            throw new InvalidOperationException("A Spool credential provider is already registered.");

        _services.AddSingleton(create);
        return this;
    }
}

internal sealed class SpoolConsumerService<TMessage, THandler>(
    Func<Func<MessageContext<TMessage>, CancellationToken, Task>, CancellationToken, Task> run,
    IServiceScopeFactory scopes)
    : BackgroundService where THandler : class, IMessageHandler<TMessage>
{
    protected override Task ExecuteAsync(CancellationToken stoppingToken) =>
        run(async (context, token) =>
        {
            await using var scope = scopes.CreateAsyncScope();
            var handler = scope.ServiceProvider.GetRequiredService<THandler>();
            await handler.HandleAsync(context, token).ConfigureAwait(false);
        }, stoppingToken);
}
