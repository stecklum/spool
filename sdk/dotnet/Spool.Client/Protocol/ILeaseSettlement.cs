namespace Spool.Client.Protocol;

internal interface ILeaseSettlement
{
    Task CompleteAsync(LeaseHandle lease, CancellationToken cancellationToken = default);
    Task<LeaseHandle> RenewAsync(LeaseHandle lease, CancellationToken cancellationToken = default);
    Task AbandonAsync(LeaseHandle lease, CancellationToken cancellationToken = default);
    Task DeadLetterAsync(LeaseHandle lease, CancellationToken cancellationToken = default);
}
