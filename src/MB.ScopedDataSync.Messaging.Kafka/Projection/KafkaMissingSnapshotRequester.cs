using MB.ScopedDataSync.Consumer.Projection;
using MB.ScopedDataSync.Messaging.Kafka.Publishing;

namespace MB.ScopedDataSync.Messaging.Kafka.Projection;

internal sealed class KafkaMissingSnapshotRequester(
    IKafkaSnapshotRequestPublisher publisher,
    string requestTopic) : IMissingSnapshotRequester
{
    public Task RequestAsync(string scope, string entityId, CancellationToken cancellationToken)
        => publisher.PublishAsync(requestTopic, scope, entityId, cancellationToken);
}
