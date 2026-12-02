using MB.ScopedDataSync.Messaging.Kafka.Dispatch;
using MB.ScopedDataSync.Messaging.Kafka.Hosting;
using MB.ScopedDataSync.Producer.Publishing;
using MB.ScopedDataSync.Tests.Support;
using Microsoft.Extensions.DependencyInjection;

namespace MB.ScopedDataSync.Tests.Messaging;

public class KafkaSnapshotRequestTests
{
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
        var binding = new KafkaSnapshotRequestBinding<PositionSnapshot, SnapshotSource>(
            "entity.positions.snapshot-requests",
            "positions",
            "entity.positions");

        var decision = await binding.HandleAsync(
            services,
            """{"scope":"positions","entityId":"inv-1"}""",
            CancellationToken.None);

        Assert.Equal(KafkaCommitDecision.Commit, decision);
        Assert.Equal(
            new PublishEntityEventRequest<PositionSnapshot>(
                "inv-1",
                "positions",
                "entity.positions",
                new PositionSnapshot("PETR4", 10),
                SnapshotTime),
            publisher.Request);
    }

    [Fact]
    public async Task Missing_source_snapshot_commits_request_without_publishing_a_null_payload()
    {
        var publisher = new RecordingScopedEventPublisher();
        var services = new ServiceCollection()
            .AddSingleton<EmptySnapshotSource>()
            .AddSingleton<IScopedDataSyncSnapshotSource<PositionSnapshot>>(
                serviceProvider => serviceProvider.GetRequiredService<EmptySnapshotSource>())
            .AddSingleton<IScopedEventPublisher>(publisher)
            .BuildServiceProvider();
        var binding = new KafkaSnapshotRequestBinding<PositionSnapshot, EmptySnapshotSource>(
            "entity.positions.snapshot-requests",
            "positions",
            "entity.positions");

        var decision = await binding.HandleAsync(
            services,
            """{"scope":"positions","entityId":"inv-missing"}""",
            CancellationToken.None);

        Assert.Equal(KafkaCommitDecision.Commit, decision);
        Assert.Null(publisher.Request);
    }

    [Fact]
    public async Task Snapshot_source_host_requires_the_producer_publisher()
    {
        using var services = new ServiceCollection().BuildServiceProvider();
        var guard = new KafkaSnapshotSourceRegistrationGuard(services);

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(
            () => guard.StartAsync(CancellationToken.None));

        Assert.Contains("AddScopedDataSyncProducer", exception.Message, StringComparison.Ordinal);
    }

    private sealed class SnapshotSource : IScopedDataSyncSnapshotSource<PositionSnapshot>
    {
        public Task<ScopedDataSyncSnapshot<PositionSnapshot>?> LoadAsync(
            string entityId,
            CancellationToken cancellationToken)
            => Task.FromResult<ScopedDataSyncSnapshot<PositionSnapshot>?>(
                new ScopedDataSyncSnapshot<PositionSnapshot>(
                    new PositionSnapshot("PETR4", 10),
                    SnapshotTime));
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
            Request = Assert.IsType<PublishEntityEventRequest<PositionSnapshot>>(request);
            return Task.FromResult(new PublishedScopedEvent(
                Guid.NewGuid(),
                request.EntityId,
                request.EntityId,
                request.Scope,
                request.Topic,
                1,
                "{}",
                request.OccurredAtUtc ?? SnapshotTime));
        }
    }
}
