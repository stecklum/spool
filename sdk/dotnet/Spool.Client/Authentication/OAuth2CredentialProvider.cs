using System.Diagnostics;
using System.Net;
using System.Text.Json;
using System.Text.Json.Serialization;
using Spool.Client.Protocol;

namespace Spool.Client;

public sealed class OAuth2Options
{
    public required Uri TokenEndpoint { get; init; }
    public required string ClientId { get; init; }

    [JsonIgnore, DebuggerBrowsable(DebuggerBrowsableState.Never)]
    public string? ClientSecret { get; init; }

    /// <summary>Supplies a fresh signed client assertion for each token request.</summary>
    [JsonIgnore, DebuggerBrowsable(DebuggerBrowsableState.Never)]
    public Func<CancellationToken, ValueTask<string>>? ClientAssertionProvider { get; init; }

    /// <summary>The absolute resource indicator sent to the token endpoint.</summary>
    public Uri? Resource { get; init; }
    public string? Scope { get; init; }
}

/// <summary>Obtains OAuth2 client-credentials tokens from a configured HTTPS endpoint.</summary>
public sealed class OAuth2CredentialProvider : ICredentialProvider
{
    private static readonly TimeSpan Cooldown = TimeSpan.FromSeconds(2);
    private readonly OAuth2Options _options;
    private readonly IHttpClientFactory _clients;
    private readonly TimeProvider _time;
    private readonly SemaphoreSlim _refreshLock = new(1);
    private CachedToken? _cached;
    private long? _failedAt;

    public OAuth2CredentialProvider(OAuth2Options options, TimeProvider? timeProvider = null)
        : this(options, HttpResources.DefaultFactory, timeProvider ?? TimeProvider.System) { }

    internal OAuth2CredentialProvider(OAuth2Options options, IHttpClientFactory clients, TimeProvider time)
    {
        ArgumentNullException.ThrowIfNull(options);
        var endpoint = options.TokenEndpoint;
        if (endpoint is not { IsAbsoluteUri: true, Scheme: "https" } || string.IsNullOrEmpty(endpoint.Host)
            || endpoint.UserInfo.Length != 0 || endpoint.Fragment.Length != 0)
            throw new ArgumentException("Use an absolute HTTPS token endpoint without user info or a fragment.", nameof(options));
        if (string.IsNullOrEmpty(options.ClientId))
            throw new ArgumentException("Configure an OAuth2 client ID.", nameof(options));
        if (options.ClientSecret is "" || (options.ClientSecret is null) == (options.ClientAssertionProvider is null))
            throw new ArgumentException("Configure exactly one client secret or client assertion provider.", nameof(options));
        if (options.Resource is { } resource && (!resource.IsAbsoluteUri || resource.UserInfo.Length != 0
            || resource.Fragment.Length != 0 || resource.OriginalString.Any(c => char.IsControl(c) || char.IsWhiteSpace(c))))
            throw new ArgumentException("Use an absolute resource URI without user info or a fragment.", nameof(options));

        _options = options;
        _clients = clients;
        _time = time;
    }

    public async ValueTask<string> GetTokenAsync(CancellationToken cancellationToken = default)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5), _time);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, deadline.Token);
        try
        {
            await _refreshLock.WaitAsync(linked.Token).ConfigureAwait(false);
            try
            {
                linked.Token.ThrowIfCancellationRequested();
                if (_cached is { } cached && cached.IsUsable(_time.GetElapsedTime(cached.RequestedAt)))
                    return cached.Reveal();
                if (_failedAt is { } failed && _time.GetElapsedTime(failed) < Cooldown)
                    throw new SpoolCredentialException("OAuth2 token refresh is cooling down.");
                try
                {
                    var fresh = await RequestTokenAsync(linked.Token).ConfigureAwait(false);
                    linked.Token.ThrowIfCancellationRequested();
                    _cached = fresh;
                    _failedAt = null;
                    return fresh.Reveal();
                }
                catch (Exception error) when (error is SpoolCredentialException or OperationCanceledException
                    or HttpRequestException or IOException or JsonException or BodyTooLargeException)
                {
                    _cached = null;
                    _failedAt = _time.GetTimestamp();
                    if (error is OperationCanceledException)
                        throw;
                    throw new SpoolCredentialException("OAuth2 token acquisition failed.");
                }
            }
            finally
            {
                _refreshLock.Release();
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw new OperationCanceledException(cancellationToken);
        }
        catch (OperationCanceledException)
        {
            throw new SpoolCredentialException("OAuth2 token acquisition exceeded its time budget.");
        }
    }

    private async Task<CachedToken> RequestTokenAsync(CancellationToken cancellationToken)
    {
        var form = new List<KeyValuePair<string, string>>
        {
            new("grant_type", "client_credentials"),
            new("client_id", _options.ClientId)
        };
        if (_options.ClientSecret is { } secret)
        {
            form.Add(new("client_secret", secret));
        }
        else
        {
            var assertion = await GetClientAssertionAsync(_options.ClientAssertionProvider!, cancellationToken).ConfigureAwait(false);
            form.Add(new("client_assertion_type", "urn:ietf:params:oauth:client-assertion-type:jwt-bearer"));
            form.Add(new("client_assertion", assertion));
        }
        if (_options.Scope is { } scope)
            form.Add(new("scope", scope));
        if (_options.Resource is { } resource)
            form.Add(new("resource", resource.OriginalString));

        cancellationToken.ThrowIfCancellationRequested();
        using var client = _clients.CreateClient(HttpResources.TokenClient);
        using var request = new HttpRequestMessage(HttpMethod.Post, _options.TokenEndpoint)
        {
            Content = new FormUrlEncodedContent(form)
        };
        var requestedAt = _time.GetTimestamp();
        using var response = await client.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, cancellationToken)
            .ConfigureAwait(false);
        if (response.StatusCode != HttpStatusCode.OK || !HttpJson.IsJson(response.Content))
            throw new SpoolCredentialException("The token endpoint rejected the request.");
        var body = await HttpJson.ReadAsync(response.Content, HttpJson.MaxTokenBytes, cancellationToken).ConfigureAwait(false);
        var dto = HttpJson.Decode<TokenDto>(body);
        if (!dto.TokenType.Equals("Bearer", StringComparison.OrdinalIgnoreCase) || !BrokerValue.IsBearer(dto.AccessToken)
            || dto.ExpiresIn is <= 0 or > 3600)
            throw new SpoolCredentialException("The token endpoint returned an invalid token response.");

        var cached = new CachedToken(dto.AccessToken, requestedAt, TimeSpan.FromSeconds(dto.ExpiresIn));
        if (!cached.IsUsable(_time.GetElapsedTime(requestedAt)))
            throw new SpoolCredentialException("The token arrived outside its usable lifetime.");
        return cached;
    }

    private static async Task<string> GetClientAssertionAsync(Func<CancellationToken, ValueTask<string>> provider,
        CancellationToken cancellationToken)
    {
        string assertion;
        try
        {
            var pending = provider(cancellationToken);
            assertion = pending.IsCompletedSuccessfully ? pending.Result
                : await pending.AsTask().WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception)
        {
            cancellationToken.ThrowIfCancellationRequested();
            throw new SpoolCredentialException("OAuth2 client assertion acquisition failed.");
        }

        if (!BrokerValue.IsBearer(assertion) || assertion.Split('.') is not [{ Length: > 0 }, { Length: > 0 }, { Length: > 0 }]
            || !assertion.All(character => char.IsAsciiLetterOrDigit(character) || character is '.' or '-' or '_'))
            throw new SpoolCredentialException("The client assertion provider returned an invalid JWT.");
        return assertion;
    }

    private sealed class CachedToken(string token, long requestedAt, TimeSpan lifetime)
    {
        internal long RequestedAt { get; } = requestedAt;
        internal string Reveal() => token;

        internal bool IsUsable(TimeSpan elapsed)
        {
            var reserve = TimeSpan.FromTicks(Math.Min(TimeSpan.FromSeconds(30).Ticks, lifetime.Ticks / 5));
            return elapsed >= TimeSpan.Zero && lifetime - elapsed > reserve;
        }
    }

    private sealed class TokenDto
    {
        [JsonPropertyName("access_token")]
        public required string AccessToken { get; init; }

        [JsonPropertyName("token_type")]
        public required string TokenType { get; init; }

        [JsonPropertyName("expires_in")]
        public required int ExpiresIn { get; init; }
    }
}
