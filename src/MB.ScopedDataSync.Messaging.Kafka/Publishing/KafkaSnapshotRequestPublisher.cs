using Confluent.Kafka;
using MB.ScopedDataSync.Messaging.Kafka.DependencyInjection;
using System.Text.Json;

namespace MB.ScopedDataSync.Messaging.Kafka.Publishing;

internal sealed class KafkaSnapshotRequestPublisher : IKafkaSnapshotRequestPublisher, IDisposable
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);
    private readonly IProducer<string, string> _producer;

    public KafkaSnapshotRequestPublisher(ScopedDataSyncKafkaOptions options)
    {
        var config = new ProducerConfig
        {
            BootstrapServers = options.BootstrapServers,
            ClientId = $"{options.ClientId}-snapshot-requests"
        };
        options.ConfigureSnapshotRequests?.Invoke(config);
        config.Acks = Acks.All;
        _producer = new ProducerBuilder<string, string>(config).Build();
    }

    public async Task PublishAsync(
        string topic,
        string scope,
        string entityId,
        CancellationToken cancellationToken)
    {
        var request = new KafkaSnapshotRequest(scope, entityId);
        await _producer.ProduceAsync(
            topic,
            new Message<string, string>
            {
                Key = entityId,
                Value = JsonSerializer.Serialize(request, JsonOptions)
            },
            cancellationToken).ConfigureAwait(false);
    }

    public void Dispose() => _producer.Dispose();

    internal sealed record KafkaSnapshotRequest(string Scope, string EntityId);
}
