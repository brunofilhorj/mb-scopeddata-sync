using MB.ScopedDataSync.Consumer.Projection;
using MB.ScopedDataSync.Messaging.Aws.Publishing;

namespace MB.ScopedDataSync.Messaging.Aws.Projection;

internal sealed class SnsMissingSnapshotRequester(
    ISnsSnapshotRequestPublisher publisher,
    string requestTopicArn) : IMissingSnapshotRequester
{
    public Task RequestAsync(string scope, string entityId, CancellationToken cancellationToken)
        => publisher.PublishAsync(requestTopicArn, scope, entityId, cancellationToken);
}
