using System.Text.Json;
using MB.ScopedDataSync.Messaging.Aws.DependencyInjection;

namespace MB.ScopedDataSync.Messaging.Aws.Publishing;

internal sealed class SnsSnapshotRequestPublisher : ISnsSnapshotRequestPublisher, IDisposable
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);
    private readonly ISnsPublishClient _client;

    public SnsSnapshotRequestPublisher(ScopedDataSyncSqsOptions options)
        : this(new AmazonSnsPublishClient(AwsClients.CreateSns(options)))
    {
    }

    internal SnsSnapshotRequestPublisher(ISnsPublishClient client)
    {
        _client = client;
    }

    public Task PublishAsync(
        string topicArn,
        string scope,
        string entityId,
        CancellationToken cancellationToken)
    {
        var arn = AwsResourceNames.RequireTopicArn(topicArn, nameof(topicArn));
        var body = JsonSerializer.Serialize(new SnsSnapshotRequest(scope, entityId), JsonOptions);
        var message = SnsPublish.Create(
            arn,
            body,
            entityId,
            Guid.NewGuid().ToString("N"),
            new Dictionary<string, string>(StringComparer.Ordinal)
            {
                ["entity-id"] = entityId,
                ["scope"] = scope
            });
        return _client.PublishAsync(message, cancellationToken);
    }

    public void Dispose()
    {
        if (_client is IDisposable disposable)
        {
            disposable.Dispose();
        }
    }

    internal sealed record SnsSnapshotRequest(string Scope, string EntityId);
}
