namespace MB.ScopedDataSync.Messaging.Kafka.Publishing;

internal interface IKafkaSnapshotRequestPublisher
{
    Task PublishAsync(
        string topic,
        string scope,
        string entityId,
        CancellationToken cancellationToken);
}
