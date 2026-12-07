using System.Net.Sockets;
using global::Amqp;
using global::Amqp.Framing;
using global::Amqp.Handler;

namespace Spool.Client.Amqp;

internal sealed class AmqpConnection
{
    internal static readonly TimeSpan OperationTimeout = TimeSpan.FromSeconds(5);

    private readonly Uri _address;
    private readonly ICredentialProvider _credentials;
    private readonly ConnectionFactory _factory;

    internal AmqpConnection(Uri address, ICredentialProvider credentials, ConnectionFactory factory)
    {
        ArgumentNullException.ThrowIfNull(address);
        ArgumentNullException.ThrowIfNull(credentials);
        if (!address.IsAbsoluteUri || address.Scheme != "amqps" || string.IsNullOrEmpty(address.Host)
            || address.UserInfo.Length != 0 || address.AbsolutePath != "/" || address.Query.Length != 0
            || address.Fragment.Length != 0 || address.Port == 0)
            throw new ArgumentException("Use an amqps origin without credentials, path, query or fragment.", nameof(address));

        _address = address;
        _credentials = credentials;
        _factory = factory;
    }

    internal async Task<AmqpLink<TLink>> OpenAsync<TLink>(Func<Session, OnAttached, TLink> attach,
        IHandler? observer, CancellationToken cancellationToken) where TLink : Link
    {
        Connection? connection = null;
        using var budget = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        budget.CancelAfter(OperationTimeout);
        try
        {
            connection = await ConnectAsync(observer, budget.Token).ConfigureAwait(false);
            return await AttachAsync(connection, new Session(connection), attach, budget.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            await CloseAsync(connection).ConfigureAwait(false);
            throw new TimeoutException("AMQP connection or attach timed out.");
        }
        catch
        {
            await CloseAsync(connection).ConfigureAwait(false);
            throw;
        }
    }

    internal async Task<Connection> ConnectAsync(IHandler? observer, CancellationToken token)
    {
        string credential;
        try
        {
            credential = await _credentials.GetTokenAsync(token).AsTask().WaitAsync(token).ConfigureAwait(false);
        }
        catch (Exception) when (!token.IsCancellationRequested)
        {
            throw new AmqpTransferException("AMQP credential acquisition failed.", SpoolFailureOutcome.NotSubmitted);
        }

        if (credential is not { Length: >= 1 and <= 16 * 1024 }
            || !credential.All(c => c is >= '!' and <= '~' && c != ','))
            throw new AmqpTransferException("The AMQP credential provider returned an invalid token.",
                SpoolFailureOutcome.NotSubmitted);

        var address = new Address(_address.IdnHost, _address.Port < 0 ? 5671 : _address.Port,
            "spool", credential, "/", "amqps");
        return await _factory.CreateAsync(address, token, observer).ConfigureAwait(false);
    }

    internal static async Task<AmqpLink<TLink>> AttachAsync<TLink>(Connection connection, Session session,
        Func<Session, OnAttached, TLink> attach, CancellationToken token) where TLink : Link
    {
        var attached = new TaskCompletionSource<Attach>(TaskCreationOptions.RunContinuationsAsynchronously);
        var link = attach(session, (_, response) => attached.TrySetResult(response));
        var closed = new TaskCompletionSource<Error?>(TaskCreationOptions.RunContinuationsAsynchronously);
        link.AddClosedCallback((_, error) => closed.TrySetResult(error));

        await Task.WhenAny(attached.Task, closed.Task).WaitAsync(token).ConfigureAwait(false);
        if (closed.Task.IsCompleted || link.IsClosed)
            throw new AmqpException(link.Error ?? new Error(ErrorCode.DetachForced));
        var response = await attached.Task.ConfigureAwait(false);
        if ((link is SenderLink ? response.Target : response.Source) is null
            || response.SndSettleMode == SenderSettleMode.Settled
            || response.RcvSettleMode != ReceiverSettleMode.First)
            throw new AmqpException(new Error(ErrorCode.NotAllowed));
        return new(connection, link, closed.Task, response);
    }

    internal static async Task CloseAsync(Connection? connection)
    {
        if (connection is null || connection.IsClosed)
            return;

        try
        {
            await connection.CloseAsync(TimeSpan.FromSeconds(1)).ConfigureAwait(false);
        }
        catch (Exception error) when (error is AmqpException or TimeoutException or IOException
            or SocketException or ObjectDisposedException)
        {
            // The connection is closing and cannot be reused.
        }
    }
}

internal sealed record AmqpLink<TLink>(Connection Connection, TLink Link, Task<Error?> Closed, Attach Response) where TLink : Link;
