using System.Globalization;
using System.Net;
using System.Text.Json;
using Spool.Client.Protocol;

namespace Spool.Client;

public interface ISpoolAdministrationClient
{
    Task<NamedResource> CreateNamespaceAsync(string name, CancellationToken cancellationToken = default);
    Task<NamedResource> GetNamespaceAsync(string name, CancellationToken cancellationToken = default);
    Task<Page<NamedResource>> ListNamespacesAsync(PageOptions? page = null, CancellationToken cancellationToken = default);
    Task<NamedResource> CreateQueueAsync(string @namespace, string name, CancellationToken cancellationToken = default);
    Task<Page<NamedResource>> ListQueuesAsync(string @namespace, PageOptions? page = null, CancellationToken cancellationToken = default);
    Task<NamedResource> CreateTopicAsync(string @namespace, string name, CancellationToken cancellationToken = default);
    Task<Page<NamedResource>> ListTopicsAsync(string @namespace, PageOptions? page = null, CancellationToken cancellationToken = default);
    Task<Subscription> CreateSubscriptionAsync(string @namespace, string topic, Subscription subscription,
        CancellationToken cancellationToken = default);
    Task<IReadOnlyList<Subscription>> ListSubscriptionsAsync(string @namespace, string topic,
        CancellationToken cancellationToken = default);
    Task<IReadOnlyList<DeadLetter>> QueryDeadLettersAsync(string @namespace, DeliveryTarget target, int limit = 10,
        CancellationToken cancellationToken = default);
    Task<IssuedApiKey> CreateApiKeyAsync(string @namespace, string application, CancellationToken cancellationToken = default);
    Task<Page<ApiKeyInfo>> ListApiKeysAsync(string @namespace, PageOptions? page = null,
        CancellationToken cancellationToken = default);
    Task RevokeApiKeyAsync(string @namespace, string keyId, CancellationToken cancellationToken = default);
}

public sealed class SpoolAdministrationClient : ISpoolAdministrationClient
{
    private const string Namespaces = "v1/namespaces";
    private readonly SpoolHttpTransport _transport;

    public SpoolAdministrationClient(Uri address, BootstrapCredentialProvider credentials, TimeProvider? timeProvider = null)
        : this(address, (ICredentialProvider)credentials, timeProvider) { }

    /// <summary>Creates a client for the broker's management origin with its own bearer credential provider.</summary>
    public SpoolAdministrationClient(Uri address, ICredentialProvider credentials, TimeProvider? timeProvider = null)
        : this(address, credentials, HttpResources.DefaultFactory, timeProvider ?? TimeProvider.System) { }

    internal SpoolAdministrationClient(Uri address, ICredentialProvider credentials, IHttpClientFactory clients, TimeProvider time)
    {
        ArgumentNullException.ThrowIfNull(credentials);
        _transport = new(BrokerValue.Address(address), clients, credentials, time);
    }

    public Task<NamedResource> CreateNamespaceAsync(string name, CancellationToken cancellationToken = default) =>
        CreateNamedAsync(Namespaces, name, cancellationToken);

    public Task<NamedResource> GetNamespaceAsync(string name, CancellationToken cancellationToken = default) =>
        ReadAsync<NameDto, NamedResource>(Scope(name), dto => SameName(dto, name), cancellationToken);

    public Task<Page<NamedResource>> ListNamespacesAsync(PageOptions? page = null, CancellationToken cancellationToken = default) =>
        ListNamesAsync(Namespaces, page, cancellationToken);

    public Task<NamedResource> CreateQueueAsync(string @namespace, string name, CancellationToken cancellationToken = default) =>
        CreateNamedAsync($"{Scope(@namespace)}/queues", name, cancellationToken);

    public Task<Page<NamedResource>> ListQueuesAsync(string @namespace, PageOptions? page = null, CancellationToken cancellationToken = default) =>
        ListNamesAsync($"{Scope(@namespace)}/queues", page, cancellationToken);

    public Task<NamedResource> CreateTopicAsync(string @namespace, string name, CancellationToken cancellationToken = default) =>
        CreateNamedAsync($"{Scope(@namespace)}/topics", name, cancellationToken);

    public Task<Page<NamedResource>> ListTopicsAsync(string @namespace, PageOptions? page = null, CancellationToken cancellationToken = default) =>
        ListNamesAsync($"{Scope(@namespace)}/topics", page, cancellationToken);

    public Task<Subscription> CreateSubscriptionAsync(string @namespace, string topic, Subscription subscription,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(subscription);
        var name = BrokerValue.EntityName(subscription.Name, nameof(subscription));
        ArgumentNullException.ThrowIfNull(subscription.Filters);
        var dto = new SubscriptionDto { Name = name, Filters = subscription.Filters.ToArray() };
        return SendJsonAsync<SubscriptionDto, Subscription>(SubscriptionsPath(@namespace, topic), HttpJson.Snapshot(dto),
            BrokerOperation.Mutation, HttpStatusCode.Created,
            response => response.Name == name ? response.ToModel() : throw new JsonException(), cancellationToken);
    }

    public Task<IReadOnlyList<Subscription>> ListSubscriptionsAsync(string @namespace, string topic,
        CancellationToken cancellationToken = default) =>
        ReadAsync<SubscriptionsDto, IReadOnlyList<Subscription>>(SubscriptionsPath(@namespace, topic),
            dto => WireValue.Map(dto.Subscriptions, subscription => subscription.ToModel()), cancellationToken);

    public Task<IReadOnlyList<DeadLetter>> QueryDeadLettersAsync(string @namespace, DeliveryTarget target, int limit = 10,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(target);
        BrokerValue.Limit(limit, 16, nameof(limit));
        return SendJsonAsync<DeadLetterResponseDto, IReadOnlyList<DeadLetter>>($"{Scope(@namespace)}/dead-letters/query",
            HttpJson.Snapshot(new DeadLetterQueryDto(TargetDto.From(target), limit)), BrokerOperation.Read, HttpStatusCode.OK,
            dto => dto.DeadLetters.Length <= limit
                ? WireValue.Map(dto.DeadLetters, letter => letter.ToModel(target))
                : throw new JsonException(), cancellationToken);
    }

    public Task<IssuedApiKey> CreateApiKeyAsync(string @namespace, string application,
        CancellationToken cancellationToken = default) =>
        SendJsonAsync<IssuedApiKeyDto, IssuedApiKey>($"{Scope(@namespace)}/api-keys",
            HttpJson.Snapshot(new CreateApiKeyDto(BrokerValue.EntityName(application, nameof(application)))),
            BrokerOperation.Mutation, HttpStatusCode.Created, dto => dto.ToIssuedModel(@namespace, application), cancellationToken);

    public Task<Page<ApiKeyInfo>> ListApiKeysAsync(string @namespace, PageOptions? page = null,
        CancellationToken cancellationToken = default) =>
        ListAsync<ApiKeyInfoDto, ApiKeyInfo>($"{Scope(@namespace)}/api-keys", page,
            BrokerValue.IsApiKeyId, dto => dto.ToModel(@namespace), cancellationToken);

    public Task RevokeApiKeyAsync(string @namespace, string keyId, CancellationToken cancellationToken = default)
    {
        if (!BrokerValue.IsApiKeyId(keyId))
            throw new ArgumentException("Expected a canonical API-key ID.", nameof(keyId));
        return _transport.ExecuteAsync(HttpMethod.Post, $"{Scope(@namespace)}/api-keys/{keyId}/revoke", null,
            BrokerOperation.Mutation, SpoolHttpTransport.StandardBudget, Expect.NoContent, cancellationToken);
    }

    private Task<NamedResource> CreateNamedAsync(string path, string name, CancellationToken token) =>
        SendJsonAsync<NameDto, NamedResource>(path, HttpJson.Snapshot(new NameDto { Name = BrokerValue.EntityName(name, nameof(name)) }),
            BrokerOperation.Mutation, HttpStatusCode.Created, dto => SameName(dto, name), token);

    private Task<Page<NamedResource>> ListNamesAsync(string path, PageOptions? page, CancellationToken token) =>
        ListAsync<NameDto, NamedResource>(path, page, BrokerValue.IsEntityName, dto => dto.ToModel(), token);

    private Task<Page<TResult>> ListAsync<TDto, TResult>(string path, PageOptions? page,
        Func<string, bool> validateCursor, Func<TDto, TResult> map, CancellationToken token) where TDto : class
    {
        page ??= new();
        int limit = BrokerValue.Limit(page.Limit, 100, nameof(page));
        path += "?limit=" + limit.ToString(CultureInfo.InvariantCulture);
        if (page.After is { } cursor)
        {
            if (!validateCursor(cursor))
                throw new ArgumentException("Invalid pagination cursor.", nameof(page));
            path += "&after=" + Uri.EscapeDataString(cursor);
        }

        return ReadAsync<PageDto<TDto>, Page<TResult>>(path, dto => dto.ToModel(limit, map, validateCursor), token);
    }

    private Task<TResult> ReadAsync<TDto, TResult>(string path, Func<TDto, TResult> map, CancellationToken token) where TDto : class =>
        _transport.ExecuteAsync(HttpMethod.Get, path, null, BrokerOperation.Read, SpoolHttpTransport.StandardBudget,
            (status, bytes) => map(Expect.Json<TDto>(status, HttpStatusCode.OK, bytes)), token);

    private Task<TResult> SendJsonAsync<TDto, TResult>(string path, byte[] body, BrokerOperation operation, HttpStatusCode expected,
        Func<TDto, TResult> map, CancellationToken token) where TDto : class =>
        _transport.ExecuteAsync(HttpMethod.Post, path, body, operation, SpoolHttpTransport.StandardBudget,
            (status, bytes) => map(Expect.Json<TDto>(status, expected, bytes)), token);

    private static string Scope(string @namespace) => $"{Namespaces}/{BrokerValue.EntityName(@namespace, nameof(@namespace))}";

    private static string SubscriptionsPath(string @namespace, string topic) =>
        $"{Scope(@namespace)}/topics/{BrokerValue.EntityName(topic, nameof(topic))}/subscriptions";

    private static NamedResource SameName(NameDto dto, string name) => dto.Name == name ? dto.ToModel() : throw new JsonException();
}
