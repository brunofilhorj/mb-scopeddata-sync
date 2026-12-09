using MB.ScopedDataSync.Abstractions.Reading;
using MB.ScopedDataSync.Producer.Publishing;

namespace MB.ScopedDataSync.AwsLocal;

internal sealed class DemoWorkload(
    IConfiguration configuration,
    AuthoritativePositionsStore store,
    IScopedEventPublisher publisher,
    IScopeReader<IReadOnlyList<PositionSnapshot>> reader,
    LocalStackReady ready,
    IHostApplicationLifetime lifetime,
    ILogger<DemoWorkload> logger) : BackgroundService
{
    private const string Scope = "positions";
    private const string SeededEntity = "inv-seeded";
    private const string LiveEntity = "inv-live";
    private const string UnknownEntity = "inv-unknown";

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await ready.WaitAsync(stoppingToken);
        try
        {
            await Task.Delay(Timeout.InfiniteTimeSpan, lifetime.ApplicationStarted);
        }
        catch (OperationCanceledException) when (lifetime.ApplicationStarted.IsCancellationRequested)
        {
        }

        // Leave time for the SQS hosted loop to enter receive after ApplicationStarted.
        await Task.Delay(TimeSpan.FromSeconds(1), stoppingToken);

        var topicArn = configuration["Aws:Topics:positions"]
            ?? throw new InvalidOperationException("Aws:Topics:positions is required.");

        store.Upsert(
            SeededEntity,
            [new PositionSnapshot("PETR4", 10)],
            DateTimeOffset.UtcNow);

        logger.LogInformation(
            "Seeded authoritative store for {EntityId}. Reading while Missing triggers RequestSnapshotOnMissing.",
            SeededEntity);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var seeded = await reader.ReadAsync(SeededEntity, stoppingToken);
                logger.LogInformation(
                    "snapshot-path entity={EntityId} status={Status} version={Version} symbols={Symbols}",
                    SeededEntity,
                    seeded.Freshness.Status,
                    seeded.Freshness.Version,
                    Format(seeded.Data));

                var livePositions = new PositionSnapshot[]
                {
                    new("VALE3", 4),
                    new("ITUB4", 20)
                };
                store.Upsert(LiveEntity, livePositions, DateTimeOffset.UtcNow);
                var published = await publisher.PublishAsync(
                    new PublishEntityEventRequest<IReadOnlyList<PositionSnapshot>>(
                        LiveEntity,
                        Scope,
                        topicArn,
                        livePositions,
                        DateTimeOffset.UtcNow),
                    stoppingToken);
                logger.LogInformation(
                    "Published live event entity={EntityId} version={Version}. Waiting for SNS→SQS apply.",
                    LiveEntity,
                    published.Version);

                await WaitForFreshAsync(LiveEntity, published.Version, stoppingToken);
                var live = await reader.ReadAsync(LiveEntity, stoppingToken);
                logger.LogInformation(
                    "live-path entity={EntityId} status={Status} version={Version} symbols={Symbols}",
                    LiveEntity,
                    live.Freshness.Status,
                    live.Freshness.Version,
                    Format(live.Data));

                var unknown = await reader.ReadAsync(UnknownEntity, stoppingToken);
                logger.LogInformation(
                    "unknown-path entity={EntityId} status={Status} (source returns null → stays Missing)",
                    UnknownEntity,
                    unknown.Freshness.Status);
            }
            catch (Exception exception) when (exception is not OperationCanceledException)
            {
                logger.LogError(exception, "Demo loop iteration failed; retrying.");
            }

            await Task.Delay(TimeSpan.FromSeconds(5), stoppingToken);
        }
    }

    private async Task WaitForFreshAsync(string entityId, long expectedVersion, CancellationToken cancellationToken)
    {
        // Give the outbox relay and SQS loop a head start before a Missing read
        // would also request a snapshot from the authoritative store.
        await Task.Delay(TimeSpan.FromMilliseconds(500), cancellationToken);

        var deadline = DateTimeOffset.UtcNow.AddSeconds(15);
        while (DateTimeOffset.UtcNow < deadline)
        {
            var read = await reader.ReadAsync(entityId, cancellationToken);
            if (read.Data is not null && read.Freshness.Version >= expectedVersion)
            {
                return;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(200), cancellationToken);
        }

        logger.LogWarning(
            "Timed out waiting for entity {EntityId} to reach version {Version}.",
            entityId,
            expectedVersion);
    }

    private static string Format(IReadOnlyList<PositionSnapshot>? positions)
    {
        if (positions is null)
        {
            return "<null>";
        }

        if (positions.Count == 0)
        {
            return "[]";
        }

        return string.Join(',', positions.Select(position => $"{position.Symbol}:{position.Quantity}"));
    }
}
