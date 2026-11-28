using System.Net;

namespace Spool.Client;

internal static class BrokerValue
{
    internal static Uri Address(Uri address)
    {
        ArgumentNullException.ThrowIfNull(address);
        if (!address.IsAbsoluteUri || string.IsNullOrEmpty(address.Host)
            || !string.IsNullOrEmpty(address.UserInfo) || !string.IsNullOrEmpty(address.Query)
            || !string.IsNullOrEmpty(address.Fragment)
            || (address.Scheme != Uri.UriSchemeHttps
                && !(address.Scheme == Uri.UriSchemeHttp
                    && IPAddress.TryParse(address.IdnHost, out var ip)
                    && IPAddress.IsLoopback(ip))))
        {
            throw new ArgumentException("Use HTTPS or HTTP on a loopback IP address without user info, query or fragment.", nameof(address));
        }

        return address.AbsolutePath.EndsWith('/') ? address : new Uri(address.AbsoluteUri + "/");
    }

    internal static string EntityName(string name, string parameter)
    {
        if (!IsEntityName(name))
            throw new ArgumentException("Expected a valid broker resource name.", parameter);
        return name;
    }

    internal static bool IsEntityName(string? name) =>
        name is { Length: >= 1 and <= 64 }
        && name[0] is >= 'a' and <= 'z'
        && !name.EndsWith('.')
        && !name.Contains("..", StringComparison.Ordinal)
        && name.All(c => c is >= 'a' and <= 'z' or >= '0' and <= '9' or '_' or '-' or '.');

    internal static bool IsApiKeyId(string? value) =>
        value is { Length: 22 } && (value[^1] is 'A' or 'Q' or 'g' or 'w') && value.All(IsBase64UrlCharacter);

    internal static bool IsApiKey(string? value) =>
        value is { Length: 75 }
        && value.StartsWith("spool_k1.", StringComparison.Ordinal)
        && IsApiKeyId(value.Substring(9, 22))
        && value[31] == '.'
        && value.AsSpan(32).IndexOfAnyExcept("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_") < 0
        && "AEIMQUYcgkosw048".Contains(value[^1]);

    internal static bool IsBearer(string? value) =>
        value is { Length: >= 1 and <= 16 * 1024 } && value.All(c => c is >= '!' and <= '~' && c != ',');

    private static bool IsBase64UrlCharacter(char c) => char.IsAsciiLetterOrDigit(c) || c is '-' or '_';

    internal static long Milliseconds(TimeSpan value, long min, long max, string parameter)
    {
        long milliseconds = value.Ticks / TimeSpan.TicksPerMillisecond;
        if (value.Ticks % TimeSpan.TicksPerMillisecond != 0 || milliseconds < min || milliseconds > max)
            throw new ArgumentOutOfRangeException(parameter, "Expected a duration within the broker range in whole milliseconds.");
        return milliseconds;
    }

    internal static int Limit(int value, int max, string parameter)
    {
        if (value < 1 || value > max)
            throw new ArgumentOutOfRangeException(parameter, "The limit is outside the broker range.");
        return value;
    }
}
