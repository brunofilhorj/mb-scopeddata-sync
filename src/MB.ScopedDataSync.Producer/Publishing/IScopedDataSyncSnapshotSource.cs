namespace MB.ScopedDataSync.Producer.Publishing;

/// <summary>Snapshot completo da entidade e, opcionalmente, o instante em que a fonte o observou.</summary>
public sealed record ScopedDataSyncSnapshot<TPayload>(
    TPayload Payload,
    DateTimeOffset? OccurredAtUtc = null);

/// <summary>
/// Fonte autoritativa consultada pelo producer em resposta a um pedido de bootstrap.
/// A entrega do pedido é pelo menos uma vez; a implementação deve ser de leitura e segura para retry.
/// </summary>
public interface IScopedDataSyncSnapshotSource<TPayload>
{
    Task<ScopedDataSyncSnapshot<TPayload>?> LoadAsync(
        string entityId,
        CancellationToken cancellationToken);
}
