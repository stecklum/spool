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
            string token;
            try
            {
                token = await _credentials.GetTokenAsync(budget.Token).AsTask().WaitAsync(budget.Token)
                    .ConfigureAwait(false);
            }
            catch (Exception) when (!budget.IsCancellationRequested)
            {
                throw new SpoolAmqpException("AMQP credential acquisition failed.", SpoolFailureOutcome.NotSubmitted);
            }

            if (token is not { Length: >= 1 and <= 16 * 1024 }
                || !token.All(c => c is >= '!' and <= '~' && c != ','))
                throw new SpoolAmqpException("The AMQP credential provider returned an invalid token.",
                    SpoolFailureOutcome.NotSubmitted);

            var address = new Address(_address.IdnHost, _address.Port < 0 ? 5671 : _address.Port,
                "spool", token, "/", "amqps");
            connection = await _factory.CreateAsync(address, budget.Token, observer).ConfigureAwait(false);
            var attached = new TaskCompletionSource<Attach>(TaskCreationOptions.RunContinuationsAsynchronously);
            var link = attach(new Session(connection), (_, response) => attached.TrySetResult(response));
            var closed = new TaskCompletionSource<Error?>(TaskCreationOptions.RunContinuationsAsynchronously);
            link.AddClosedCallback((_, error) => closed.TrySetResult(error));

            await Task.WhenAny(attached.Task, closed.Task).WaitAsync(budget.Token).ConfigureAwait(false);
            if (closed.Task.IsCompleted || link.IsClosed)
                throw new AmqpException(link.Error ?? new Error(ErrorCode.DetachForced));
            var response = await attached.Task.ConfigureAwait(false);
            if ((link is SenderLink ? response.Target : response.Source) is null
                || response.SndSettleMode == SenderSettleMode.Settled
                || response.RcvSettleMode != ReceiverSettleMode.First)
                throw new AmqpException(new Error(ErrorCode.NotAllowed));
            return new AmqpLink<TLink>(connection, link, closed.Task);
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

internal sealed record AmqpLink<TLink>(Connection Connection, TLink Link, Task<Error?> Closed) where TLink : Link;
