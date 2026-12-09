using System.Text.Json;
using MB.ScopedDataSync.Abstractions.Errors;
using MB.ScopedDataSync.Abstractions.Projection;
using MB.ScopedDataSync.Abstractions.Reading;
using MB.ScopedDataSync.Abstractions.Serialization;
using MB.ScopedDataSync.Caching.InMemory.DependencyInjection;
using MB.ScopedDataSync.Consumer.DependencyInjection;
using MB.ScopedDataSync.Messaging.Aws;
using MB.ScopedDataSync.Messaging.Aws.DependencyInjection;
using MB.ScopedDataSync.Messaging.Aws.Dispatch;
using MB.ScopedDataSync.Messaging.Aws.Hosting;
using MB.ScopedDataSync.Tests.Support;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace MB.ScopedDataSync.Tests.Messaging;

public class SqsConsumerTests
{
    private const string PositionsQueue = "https://sqs.us-east-1.amazonaws.com/123456789012/positions";
    private const string ProfileQueue = "https://sqs.us-east-1.amazonaws.com/123456789012/profile";
    private const string PositionsTopic = "arn:aws:sns:us-east-1:123456789012:entity-positions";

    [Fact]
    public async Task Queue_registration_is_visible_to_the_host_in_either_order()
    {
        var sqsFirst = await SubscribeAsync(sqsBeforeScopes: true);
        var scopesFirst = await SubscribeAsync(sqsBeforeScopes: false);

        Assert.Equal([PositionsQueue, ProfileQueue], sqsFirst);
        Assert.Equal([PositionsQueue, ProfileQueue], scopesFirst);
    }

    [Fact]
    public async Task Host_start_requires_both_the_client_and_a_queue()
    {
        var queueOnly = new ServiceCollection();
        queueOnly.AddScopedDataSync<PositionSnapshot>(builder =>
        {
            builder.WithScope("positions");
            builder.UseInMemoryCache();
            builder.FromSqsQueue(PositionsQueue);
        });

        var clientOnly = new ServiceCollection();
        clientOnly.AddSingleton<ISqsConsumerLoop>(new RecordingSqsLoop());
        clientOnly.AddScopedDataSyncSqs(ConfigureClient);

        await using var queueProvider = queueOnly.BuildServiceProvider();
        await using var clientProvider = clientOnly.BuildServiceProvider();
        var guard = Assert.Single(queueProvider.GetServices<IHostedService>().OfType<SqsSubscriptionGuard>());
        var host = Assert.Single(clientProvider.GetServices<IHostedService>().OfType<SqsConsumerHost>());

        await Assert.ThrowsAsync<InvalidOperationException>(() => guard.StartAsync(CancellationToken.None));
        await host.StartAsync(CancellationToken.None);
        await Assert.ThrowsAsync<InvalidOperationException>(() => host.ExecuteTask!);
    }

    [Fact]
    public void The_same_scope_accepts_one_queue_and_the_url_rejects_whitespace()
    {
        var duplicated = Assert.Throws<InvalidOperationException>(() =>
            new ServiceCollection().AddScopedDataSync<PositionSnapshot>(builder =>
            {
                builder.UseInMemoryCache();
                builder.FromSqsQueue(PositionsQueue);
                builder.FromSqsQueue(ProfileQueue);
            }));
        var blank = Assert.Throws<ArgumentException>(() =>
            new ServiceCollection().AddScopedDataSync<PositionSnapshot>(builder =>
            {
                builder.UseInMemoryCache();
                builder.FromSqsQueue("https://sqs.us-east-1.amazonaws.com/123/entity positions");
            }));

        Assert.Contains("PositionSnapshot", duplicated.Message, StringComparison.Ordinal);
        Assert.Equal("queueUrl", blank.ParamName);
    }

    [Fact]
    public async Task Sns_notification_is_what_the_reader_returns_and_a_replay_is_deleted()
    {
        await using var provider = BuildPositions();
        var binding = SingleBinding(provider);
        var body = Notification(Envelope("inv-1", "positions", 1, new PositionSnapshot("PETR4", 10)));

        var first = await binding.HandleAsync(provider, body, CancellationToken.None);
        var second = await binding.HandleAsync(provider, body, CancellationToken.None);
        var read = await provider.GetRequiredService<IScopeReader<PositionSnapshot>>()
            .ReadAsync("inv-1");

        Assert.Equal(SqsCommitDecision.Delete, first);
        Assert.Equal(SqsCommitDecision.Delete, second);
        Assert.Equal(DataFreshnessStatus.Fresh, read.Freshness.Status);
        Assert.Equal(new PositionSnapshot("PETR4", 10), read.Data);
        Assert.Equal(1, read.Freshness.Version);
    }

    [Fact]
    public async Task Invalid_payload_is_deleted_after_recording_the_failure()
    {
        var handler = new RecordingErrorHandler();
        await using var provider = BuildPositions(handler);
        var binding = SingleBinding(provider);
        var broken = Notification(Envelope("inv-1", "positions", 1, payload: null));

        var decision = await binding.HandleAsync(provider, broken, CancellationToken.None);
        var read = await provider.GetRequiredService<IScopeReader<PositionSnapshot>>()
            .ReadAsync("inv-1");

        Assert.Equal(SqsCommitDecision.Delete, decision);
        Assert.Equal(DataFreshnessStatus.Missing, read.Freshness.Status);
        Assert.Null(read.Data);
        Assert.Equal(1, read.Freshness.ConsecutiveFailures);
        Assert.Empty(handler.Failures);
    }

    [Fact]
    public async Task Store_failure_leaves_the_message_in_the_queue()
    {
        var handler = new RecordingErrorHandler();
        var services = new ServiceCollection();
        services.AddSingleton<IScopedDataSyncErrorHandler>(handler);
        services.AddScopedDataSync<PositionSnapshot>(builder =>
        {
            builder.WithScope("positions");
            builder.UseCacheProvider(new ThrowingCacheRegistration<PositionSnapshot>());
            builder.FromSqsQueue(PositionsQueue);
        });
        await using var provider = services.BuildServiceProvider();
        var binding = SingleBinding(provider);

        var decision = await binding.HandleAsync(
            provider,
            Notification(Envelope("inv-1", "positions", 1, new PositionSnapshot("PETR4", 10))),
            CancellationToken.None);

        Assert.Equal(SqsCommitDecision.Retry, decision);
        var failure = Assert.Single(handler.Failures);
        Assert.Equal(ScopedDataSyncFailureKind.SqsMessageRetrying, failure.Kind);
        Assert.Equal("positions", failure.Scope);
        Assert.Equal("inv-1", failure.EntityId);
        Assert.Equal("sqs.apply", failure.Operation);
    }

    [Fact]
    public async Task Unreadable_notification_is_deleted_without_a_failure_row()
    {
        await using var provider = BuildPositions();
        var binding = SingleBinding(provider);

        var decision = await binding.HandleAsync(
            provider,
            Notification("not-json"),
            CancellationToken.None);
        var read = await provider.GetRequiredService<IScopeReader<PositionSnapshot>>()
            .ReadAsync("inv-1");

        Assert.Equal(SqsCommitDecision.Delete, decision);
        Assert.Equal(DataFreshnessStatus.Missing, read.Freshness.Status);
        Assert.Equal(0, read.Freshness.ConsecutiveFailures);
    }

    [Fact]
    public async Task Subscription_control_message_is_deleted()
    {
        await using var provider = BuildPositions();
        var binding = SingleBinding(provider);
        var control = JsonSerializer.Serialize(new
        {
            Type = "SubscriptionConfirmation",
            TopicArn = PositionsTopic,
            Message = "confirm"
        });

        var decision = await binding.HandleAsync(provider, control, CancellationToken.None);

        Assert.Equal(SqsCommitDecision.Delete, decision);
    }

    private static async Task<IReadOnlyList<string>> SubscribeAsync(bool sqsBeforeScopes)
    {
        var loop = new RecordingSqsLoop();
        var services = new ServiceCollection();
        services.AddSingleton<ISqsConsumerLoop>(loop);
        if (sqsBeforeScopes)
        {
            services.AddScopedDataSyncSqs(ConfigureClient);
        }

        services.AddScopedDataSync<PositionSnapshot>(builder =>
        {
            builder.WithScope("positions");
            builder.UseInMemoryCache();
            builder.FromSqsQueue(PositionsQueue);
        });
        services.AddScopedDataSync<AccountProfile>(builder =>
        {
            builder.WithScope("profile");
            builder.UseInMemoryCache();
            builder.FromSqsQueue(ProfileQueue);
        });
        if (!sqsBeforeScopes)
        {
            services.AddScopedDataSyncSqs(ConfigureClient);
        }

        await using var provider = services.BuildServiceProvider();
        var started = new List<IHostedService>();
        foreach (var hosted in provider.GetServices<IHostedService>())
        {
            await hosted.StartAsync(CancellationToken.None);
            started.Add(hosted);
        }

        try
        {
            foreach (var hosted in started.OfType<BackgroundService>())
            {
                await hosted.ExecuteTask!;
            }

            return loop.QueueUrls.ToArray();
        }
        finally
        {
            foreach (var hosted in started.AsEnumerable().Reverse())
            {
                await hosted.StopAsync(CancellationToken.None);
            }
        }
    }

    private static ServiceProvider BuildPositions(IScopedDataSyncErrorHandler? handler = null)
    {
        var services = new ServiceCollection();
        if (handler is not null)
        {
            services.AddSingleton(handler);
        }

        services.AddScopedDataSync<PositionSnapshot>(builder =>
        {
            builder.WithScope("positions");
            builder.UseInMemoryCache();
            builder.FromSqsQueue(PositionsQueue);
        });
        return services.BuildServiceProvider();
    }

    private static ISqsQueueBinding SingleBinding(IServiceProvider provider)
        => Assert.Single(provider.GetServices<ISqsQueueBinding>());

    private static void ConfigureClient(ScopedDataSyncSqsOptions options)
    {
        options.Region = "us-east-1";
    }

    private static string Envelope(string entityId, string scope, long version, PositionSnapshot? payload)
        => JsonSerializer.Serialize(
            new
            {
                entityId,
                scope,
                version,
                occurredAtUtc = DateTimeOffset.UtcNow,
                payload
            },
            ScopedDataSyncJson.Options);

    private static string Notification(string message)
        => JsonSerializer.Serialize(new
        {
            Type = "Notification",
            TopicArn = PositionsTopic,
            Message = message
        });

    private sealed class RecordingSqsLoop : ISqsConsumerLoop
    {
        public List<string> QueueUrls { get; } = [];

        public Task RunAsync(
            ScopedDataSyncSqsOptions options,
            IReadOnlyCollection<string> queueUrls,
            Func<string, string, CancellationToken, Task<SqsCommitDecision>> dispatch,
            CancellationToken cancellationToken)
        {
            QueueUrls.AddRange(queueUrls);
            return Task.CompletedTask;
        }
    }

    private sealed class ThrowingCacheRegistration<TPayload> : CacheProviderRegistration<TPayload>
    {
        public override IProjectionStore<TPayload> CreateStore(
            IServiceProvider serviceProvider,
            ScopedDataSyncRegistrationContext context)
            => new ThrowingStore<TPayload>();
    }

    private sealed class ThrowingStore<TPayload> : IProjectionStore<TPayload>
    {
        public Task<ProjectionRecord<TPayload>?> GetAsync(string entityId, CancellationToken cancellationToken)
            => Task.FromResult<ProjectionRecord<TPayload>?>(null);

        public Task<ProjectionWriteResult> TryApplyAsync(
            string entityId,
            long version,
            TPayload payload,
            DateTimeOffset updatedAtUtc,
            CancellationToken cancellationToken)
            => throw new IOException("store down");

        public Task RecordFailureAsync(
            string entityId,
            DateTimeOffset failedAtUtc,
            string reason,
            CancellationToken cancellationToken)
            => Task.CompletedTask;
    }
}
