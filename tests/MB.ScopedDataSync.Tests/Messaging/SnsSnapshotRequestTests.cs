using System.Text.Json;
using MB.ScopedDataSync.Messaging.Aws.Dispatch;
using MB.ScopedDataSync.Messaging.Aws.Hosting;
using MB.ScopedDataSync.Messaging.Aws.Publishing;
using MB.ScopedDataSync.Producer.Publishing;
using MB.ScopedDataSync.Tests.Support;
using Microsoft.Extensions.DependencyInjection;

namespace MB.ScopedDataSync.Tests.Messaging;

public class SnsSnapshotRequestTests
{
    private const string EventTopic = "arn:aws:sns:us-east-1:123456789012:entity-positions";
    private const string RequestQueue = "https://sqs.us-east-1.amazonaws.com/123456789012/positions-snapshot-requests";
    private static readonly DateTimeOffset SnapshotTime = new(2026, 11, 25, 12, 0, 0, TimeSpan.Zero);

    [Fact]
    public async Task Snapshot_request_publishes_source_data_through_the_versioned_outbox_publisher()
    {
        var publisher = new RecordingScopedEventPublisher();
        var services = new ServiceCollection()
            .AddSingleton<SnapshotSource>()
            .AddSingleton<IScopedDataSyncSnapshotSource<PositionSnapshot>>(
                serviceProvider => serviceProvider.GetRequiredService<SnapshotSource>())
            .AddSingleton<IScopedEventPublisher>(publisher)
            .BuildServiceProvider();
        var binding = new SnsSnapshotRequestBinding<PositionSnapshot, SnapshotSource>(
            RequestQueue,
            "positions",
            EventTopic);

        var decision = await binding.HandleAsync(
            services,
            Notification("""{"scope":"positions","entityId":"inv-1"}"""),
            CancellationToken.None);

        Assert.Equal(SqsCommitDecision.Delete, decision);
        Assert.Equal(
            new PublishEntityEventRequest<PositionSnapshot>(
                "inv-1",
                "positions",
                EventTopic,
                new PositionSnapshot("PETR4", 10),
                SnapshotTime),
            publisher.Request);
    }

    [Fact]
    public async Task Missing_source_snapshot_deletes_the_request_without_publishing_a_null_payload()
    {
        var publisher = new RecordingScopedEventPublisher();
        var services = new ServiceCollection()
            .AddSingleton<EmptySnapshotSource>()
            .AddSingleton<IScopedDataSyncSnapshotSource<PositionSnapshot>>(
                serviceProvider => serviceProvider.GetRequiredService<EmptySnapshotSource>())
            .AddSingleton<IScopedEventPublisher>(publisher)
            .BuildServiceProvider();
        var binding = new SnsSnapshotRequestBinding<PositionSnapshot, EmptySnapshotSource>(
            RequestQueue,
            "positions",
            EventTopic);

        var decision = await binding.HandleAsync(
            services,
            Notification("""{"scope":"positions","entityId":"inv-missing"}"""),
            CancellationToken.None);

        Assert.Equal(SqsCommitDecision.Delete, decision);
        Assert.Null(publisher.Request);
    }

    [Fact]
    public async Task Snapshot_source_host_requires_the_producer_and_the_sqs_consumer()
    {
        using var services = new ServiceCollection().BuildServiceProvider();
        var guard = new SnsSnapshotSourceRegistrationGuard(services);

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(
            () => guard.StartAsync(CancellationToken.None));

        Assert.Contains("AddScopedDataSyncProducer", exception.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Fifo_snapshot_request_uses_a_fresh_deduplication_id()
    {
        var client = new RecordingSnsClient();
        var publisher = new SnsSnapshotRequestPublisher(client);

        await publisher.PublishAsync(
            "arn:aws:sns:us-east-1:123456789012:entity-positions-snapshot-requests.fifo",
            "positions",
            "inv-1",
            CancellationToken.None);
        await publisher.PublishAsync(
            "arn:aws:sns:us-east-1:123456789012:entity-positions-snapshot-requests.fifo",
            "positions",
            "inv-1",
            CancellationToken.None);

        Assert.Equal("inv-1", client.Messages[0].MessageGroupId);
        Assert.NotEqual(client.Messages[0].MessageDeduplicationId, client.Messages[1].MessageDeduplicationId);
    }

    private static string Notification(string message)
        => JsonSerializer.Serialize(new
        {
            Type = "Notification",
            TopicArn = "arn:aws:sns:us-east-1:123456789012:entity-positions-snapshot-requests",
            Message = message
        });

    private sealed class SnapshotSource : IScopedDataSyncSnapshotSource<PositionSnapshot>
    {
        public Task<ScopedDataSyncSnapshot<PositionSnapshot>?> LoadAsync(
            string entityId,
            CancellationToken cancellationToken)
            => Task.FromResult<ScopedDataSyncSnapshot<PositionSnapshot>?>(
                new ScopedDataSyncSnapshot<PositionSnapshot>(new PositionSnapshot("PETR4", 10), SnapshotTime));
    }

    private sealed class EmptySnapshotSource : IScopedDataSyncSnapshotSource<PositionSnapshot>
    {
        public Task<ScopedDataSyncSnapshot<PositionSnapshot>?> LoadAsync(
            string entityId,
            CancellationToken cancellationToken)
            => Task.FromResult<ScopedDataSyncSnapshot<PositionSnapshot>?>(null);
    }

    private sealed class RecordingScopedEventPublisher : IScopedEventPublisher
    {
        public PublishEntityEventRequest<PositionSnapshot>? Request { get; private set; }

        public Task<PublishedScopedEvent> PublishAsync<TPayload>(
            PublishEntityEventRequest<TPayload> request,
            CancellationToken cancellationToken = default)
        {
            Request = request as PublishEntityEventRequest<PositionSnapshot>;
            return Task.FromResult(new PublishedScopedEvent(
                Guid.NewGuid(),
                request.EntityId,
                request.EntityId,
                request.Scope,
                request.Topic,
                1,
                "[]",
                request.OccurredAtUtc ?? SnapshotTime));
        }
    }

    private sealed class RecordingSnsClient : ISnsPublishClient
    {
        public List<SnsOutboundMessage> Messages { get; } = [];

        public Task PublishAsync(SnsOutboundMessage message, CancellationToken cancellationToken)
        {
            Messages.Add(message);
            return Task.CompletedTask;
        }
    }
}
