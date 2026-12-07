using System.Diagnostics;

namespace Spool.Client;

public interface ICredentialProvider
{
    ValueTask<string> GetTokenAsync(CancellationToken cancellationToken = default);
}

internal static class BearerCredentials
{
    internal static async ValueTask<string> ReadAsync(ICredentialProvider provider, CancellationToken token)
    {
        string credential;
        try
        {
            var pending = provider.GetTokenAsync(token);
            credential = pending.IsCompletedSuccessfully
                ? pending.Result
                : await pending.AsTask().WaitAsync(token).ConfigureAwait(false);
        }
        catch (Exception)
        {
            token.ThrowIfCancellationRequested();
            throw new SpoolCredentialException("The credential provider could not supply a bearer token.");
        }

        if (!BrokerValue.IsBearer(credential))
            throw new SpoolCredentialException("The credential provider returned an invalid bearer token.");
        return credential;
    }
}

[DebuggerDisplay("API-key credential (redacted)")]
public sealed class ApiKeyCredentialProvider : ICredentialProvider
{
    [DebuggerBrowsable(DebuggerBrowsableState.Never)]
    private readonly string _apiKey;

    public ApiKeyCredentialProvider(string apiKey)
    {
        if (!BrokerValue.IsApiKey(apiKey))
            throw new ArgumentException("Expected a canonical SPOOL API key.", nameof(apiKey));
        _apiKey = apiKey;
    }

    public ValueTask<string> GetTokenAsync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return ValueTask.FromResult(_apiKey);
    }
}

[DebuggerDisplay("Bootstrap credential (redacted)")]
public sealed class BootstrapCredentialProvider : ICredentialProvider
{
    [DebuggerBrowsable(DebuggerBrowsableState.Never)]
    private readonly string _token;

    public BootstrapCredentialProvider(string token)
    {
        if (token is not { Length: 64 } || !token.All(char.IsAsciiHexDigit))
            throw new ArgumentException("Expected a 64-character hexadecimal SPOOL bootstrap token.", nameof(token));
        _token = token;
    }

    public ValueTask<string> GetTokenAsync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return ValueTask.FromResult(_token);
    }
}
