using MB.ScopedDataSync.Producer.Publishing;

namespace MB.ScopedDataSync.AwsLocal;

internal sealed class PositionSnapshotSource(AuthoritativePositionsStore store)
    : IScopedDataSyncSnapshotSource<IReadOnlyList<PositionSnapshot>>
{
    public Task<ScopedDataSyncSnapshot<IReadOnlyList<PositionSnapshot>>?> LoadAsync(
        string entityId,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var current = store.Get(entityId);
        if (current is null)
        {
            return Task.FromResult<ScopedDataSyncSnapshot<IReadOnlyList<PositionSnapshot>>?>(null);
        }

        return Task.FromResult<ScopedDataSyncSnapshot<IReadOnlyList<PositionSnapshot>>?>(
            new ScopedDataSyncSnapshot<IReadOnlyList<PositionSnapshot>>(
                current.Value.Positions,
                current.Value.UpdatedAtUtc));
    }
}
