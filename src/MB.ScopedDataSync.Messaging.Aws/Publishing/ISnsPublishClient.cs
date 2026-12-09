namespace MB.ScopedDataSync.Messaging.Aws.Publishing;

internal interface ISnsPublishClient
{
    Task PublishAsync(SnsOutboundMessage message, CancellationToken cancellationToken);
}
