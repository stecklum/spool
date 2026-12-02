using System.Diagnostics;

namespace Spool.Client;

public sealed record NamedResource(string Name);
public sealed record Subscription(string Name, IReadOnlyList<string> Filters);
public sealed record Page<T>(IReadOnlyList<T> Items, string? NextAfter);
public sealed record PageOptions(int Limit = 50, string? After = null);

public sealed record ApiKeyInfo(
    string KeyId,
    string Namespace,
    string Application,
    DateTimeOffset CreatedAt,
    DateTimeOffset? RevokedAt)
{
    public DateTimeOffset? ExpiresAt { get; init; }
}

[DebuggerDisplay("API key {Info.KeyId} (credential redacted)")]
public sealed class IssuedApiKey
{
    [DebuggerBrowsable(DebuggerBrowsableState.Never)]
    private readonly string _apiKey;

    internal IssuedApiKey(ApiKeyInfo info, string apiKey)
    {
        Info = info;
        _apiKey = apiKey;
    }

    public ApiKeyInfo Info { get; }

    /// <summary>Returns the credential issued by this create call. Store it securely.</summary>
    public string RevealApiKey() => _apiKey;

    public override string ToString() => $"API key {Info.KeyId} (credential redacted)";
}
