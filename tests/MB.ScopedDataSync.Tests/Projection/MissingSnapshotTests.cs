using MB.ScopedDataSync.Abstractions.Alerts;
using MB.ScopedDataSync.Abstractions.Errors;
using MB.ScopedDataSync.Abstractions.Instrumentation;
using MB.ScopedDataSync.Abstractions.Projection;
using MB.ScopedDataSync.Abstractions.Reading;
using MB.ScopedDataSync.Caching.InMemory.DependencyInjection;
using MB.ScopedDataSync.Consumer.DependencyInjection;
using MB.ScopedDataSync.Consumer.Projection;
using MB.ScopedDataSync.Consumer.Staleness;
using MB.ScopedDataSync.Tests.Support;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;

namespace MB.ScopedDataSync.Tests.Projection;

public class MissingSnapshotTests
{
    private static readonly DateTimeOffset Now = new(2026, 11, 25, 12, 0, 0, TimeSpan.Zero);

    [Fact]
    public async Task Read_requests_snapshot_and_returns_it_after_the_event_is_applied()
    {
        var durable = new FakeProjectionStore<PositionSnapshot>();
        var cache = new FakeProjectionStore<PositionSnapshot>();
        ProjectionCoordinator<PositionSnapshot>? coordinator = null;
        var requester = new CallbackSnapshotRequester(async (scope, entityId, cancellationToken) =>
        {
            Assert.Equal("positions", scope);
            Assert.Equal("inv-1", entityId);
            await coordinator!.ApplyAsync(
                new ScopedEventEnvelope<PositionSnapshot>(
                    entityId,
                    scope,
                    1,
                    new PositionSnapshot("PETR4", 10),
                    Now),
                cancellationToken);
        });
        coordinator = new ProjectionCoordinator<PositionSnapshot>(
            "positions",
            new StalenessOptions(),
            cache,
            durable,
            new InMemoryAlertCooldownGate(),
            NullStaleAlertSink.Instance,
            NullScopedDataSyncErrorHandler.Instance,
            NoOpScopedDataSyncInstrumentation.Instance,
            new FixedTimeProvider(Now),
            NullLogger.Instance,
            requester,
            new MissingSnapshotOptions());

        var result = await coordinator.ReadAsync("inv-1", CancellationToken.None);

        Assert.Equal(new PositionSnapshot("PETR4", 10), result.Data);
        Assert.Equal(DataFreshnessStatus.Fresh, result.Freshness.Status);
        Assert.Equal(1, (await durable.GetAsync("inv-1", CancellationToken.None))!.Version);
        Assert.Equal(1, (await cache.GetAsync("inv-1", CancellationToken.None))!.Version);
    }

    [Fact]
    public async Task Read_keeps_missing_behavior_when_snapshot_requests_are_not_enabled()
    {
        var services = new ServiceCollection();
        services.AddScopedDataSync<PositionSnapshot>(builder => builder.UseInMemoryCache());
        using var provider = services.BuildServiceProvider();

        var result = await provider.GetRequiredService<IScopeReader<PositionSnapshot>>()
            .ReadAsync("inv-1", CancellationToken.None);

        Assert.Null(result.Data);
        Assert.Equal(DataFreshnessStatus.Missing, result.Freshness.Status);
    }

    [Fact]
    public async Task Read_returns_missing_when_no_snapshot_arrives_before_the_timeout()
    {
        var coordinator = new ProjectionCoordinator<PositionSnapshot>(
            "positions",
            new StalenessOptions(),
            new FakeProjectionStore<PositionSnapshot>(),
            new FakeProjectionStore<PositionSnapshot>(),
            new InMemoryAlertCooldownGate(),
            NullStaleAlertSink.Instance,
            NullScopedDataSyncErrorHandler.Instance,
            NoOpScopedDataSyncInstrumentation.Instance,
            TimeProvider.System,
            NullLogger.Instance,
            new CallbackSnapshotRequester((_, _, cancellationToken) =>
                Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken)),
            new MissingSnapshotOptions
            {
                WaitTimeout = TimeSpan.FromMilliseconds(25),
                PollInterval = TimeSpan.FromMilliseconds(2)
            });

        var result = await coordinator.ReadAsync("inv-1", CancellationToken.None);

        Assert.Null(result.Data);
        Assert.Equal(DataFreshnessStatus.Missing, result.Freshness.Status);
    }

    private sealed class CallbackSnapshotRequester(
        Func<string, string, CancellationToken, Task> request) : IMissingSnapshotRequester
    {
        public Task RequestAsync(string scope, string entityId, CancellationToken cancellationToken)
            => request(scope, entityId, cancellationToken);
    }
}
