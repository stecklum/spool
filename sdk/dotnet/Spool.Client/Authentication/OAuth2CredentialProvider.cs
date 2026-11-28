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
    public required string ClientSecret { get; init; }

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
        if (string.IsNullOrEmpty(options.ClientId) || string.IsNullOrEmpty(options.ClientSecret))
            throw new ArgumentException("OAuth2 client credentials must be configured.", nameof(options));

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
            new("client_id", _options.ClientId),
            new("client_secret", _options.ClientSecret)
        };
        if (_options.Scope is { } scope)
            form.Add(new("scope", scope));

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
