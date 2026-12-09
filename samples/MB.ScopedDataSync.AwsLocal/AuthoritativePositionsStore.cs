namespace MB.ScopedDataSync.AwsLocal;

/// <summary>Fonte autoritativa local do sample. Em produção seria o repositório de negócio.</summary>
internal sealed class AuthoritativePositionsStore
{
    private readonly object _gate = new();
    private readonly Dictionary<string, (IReadOnlyList<PositionSnapshot> Positions, DateTimeOffset UpdatedAtUtc)> _entities = new(StringComparer.Ordinal);

    public void Upsert(string entityId, IReadOnlyList<PositionSnapshot> positions, DateTimeOffset updatedAtUtc)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(entityId);
        ArgumentNullException.ThrowIfNull(positions);
        lock (_gate)
        {
            _entities[entityId] = (positions, updatedAtUtc);
        }
    }

    public (IReadOnlyList<PositionSnapshot> Positions, DateTimeOffset UpdatedAtUtc)? Get(string entityId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(entityId);
        lock (_gate)
        {
            return _entities.TryGetValue(entityId, out var current) ? current : null;
        }
    }
}
