namespace Spool.Client.Protocol;

// Discovery runs before binding. Receipts and settlement must target the verified instance.
internal interface IAmqpControl
{
    string Namespace { get; }
    Task<AmqpCapabilitiesDto> GetAmqpCapabilitiesAsync(CancellationToken cancellationToken);
    Task<Guid> GetAmqpInstanceAsync(CancellationToken cancellationToken);
    IAmqpInstanceControl ForAmqpInstance(Guid instance);
}

internal interface IAmqpInstanceControl : ILeaseSettlement
{
    Task<PublishReceipt> ReadAmqpReceiptAsync(Guid id, CancellationToken cancellationToken);
}
