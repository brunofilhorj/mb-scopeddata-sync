namespace MB.ScopedDataSync.Messaging.Aws.Publishing;

internal interface ISnsSnapshotRequestPublisher
{
    Task PublishAsync(
        string topicArn,
        string scope,
        string entityId,
        CancellationToken cancellationToken);
}
