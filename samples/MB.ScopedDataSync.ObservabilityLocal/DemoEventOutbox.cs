using MB.ScopedDataSync.Producer.Outbox;
using MB.ScopedDataSync.Producer.Publishing;

namespace MB.ScopedDataSync.ObservabilityLocal;

internal sealed class DemoEventOutbox : IEventOutbox
{
    private readonly object _gate = new();
    private readonly Dictionary<(string EntityId, string Scope), long> _versions = [];

    public Task<PublishedScopedEvent> AppendAsync(
        NewOutboxEvent newEvent,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(newEvent);
        cancellationToken.ThrowIfCancellationRequested();

        lock (_gate)
        {
            var key = (newEvent.EntityId, newEvent.Scope);
            var version = _versions.GetValueOrDefault(key) + 1;
            var protectedPayload = newEvent.PayloadFactory?.Invoke(version);
            var published = new PublishedScopedEvent(
                newEvent.EventId,
                newEvent.EntityId,
                newEvent.EntityId,
                newEvent.Scope,
                newEvent.Topic,
                version,
                protectedPayload?.PayloadJson ?? newEvent.PayloadJson,
                newEvent.OccurredAtUtc,
                protectedPayload?.ProtectionJson);
            _versions[key] = version;
            return Task.FromResult(published);
        }
    }
}
