using MB.ScopedDataSync.Messaging.Aws.DependencyInjection;
using MB.ScopedDataSync.Producer.Outbox;

namespace MB.ScopedDataSync.Messaging.Aws.Publishing;

internal sealed class SnsOutboxPublisher : IOutboxKafkaPublisher, IDisposable
{
    private readonly ISnsPublishClient _client;

    public SnsOutboxPublisher(ScopedDataSyncSnsProducerOptions options)
        : this(new AmazonSnsPublishClient(AwsClients.CreateSns(options)))
    {
    }

    internal SnsOutboxPublisher(ISnsPublishClient client)
    {
        _client = client;
    }

    public Task PublishAsync(OutboxKafkaMessage message, CancellationToken cancellationToken)
        => _client.PublishAsync(SnsPublish.ForOutbox(message), cancellationToken);

    public void Dispose()
    {
        if (_client is IDisposable disposable)
        {
            disposable.Dispose();
        }
    }
}
