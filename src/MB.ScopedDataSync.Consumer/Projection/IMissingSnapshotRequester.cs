namespace MB.ScopedDataSync.Consumer.Projection;

/// <summary>Publica um pedido para a fonte autoritativa construir o snapshot inicial.</summary>
public interface IMissingSnapshotRequester
{
    Task RequestAsync(string scope, string entityId, CancellationToken cancellationToken);
}
