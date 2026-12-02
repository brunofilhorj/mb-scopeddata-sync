using MB.ScopedDataSync.Messaging.Kafka.Hosting;
using MB.ScopedDataSync.Messaging.Kafka.Publishing;
using MB.ScopedDataSync.Producer.Publishing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using System.Text.Json;

namespace MB.ScopedDataSync.Messaging.Kafka.Dispatch;

internal sealed class KafkaSnapshotRequestBinding<TPayload, TSource>(
    string requestTopic,
    string scope,
    string eventTopic) : IKafkaTopicBinding
    where TSource : class, IScopedDataSyncSnapshotSource<TPayload>
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    public string Topic { get; } = requestTopic;

    public async Task<KafkaCommitDecision> HandleAsync(
        IServiceProvider services,
        string? value,
        CancellationToken cancellationToken)
    {
        var logger = services.GetService<ILoggerFactory>()?.CreateLogger<KafkaSnapshotRequestBinding<TPayload, TSource>>()
            ?? NullLogger<KafkaSnapshotRequestBinding<TPayload, TSource>>.Instance;
        var errors = services.GetService<IScopedDataSyncErrorHandler>() ?? NullScopedDataSyncErrorHandler.Instance;
        var request = Deserialize(value);
        if (request is null)
        {
            logger.LogWarning(
                "Kafka snapshot request topic {Topic} delivered an invalid request. The offset will be committed.",
                Topic);
            return KafkaCommitDecision.Commit;
        }

        try
        {
            SyncNameRules.ThrowIfInvalidEntityId(request.EntityId);
            SyncNameRules.ThrowIfInvalidScope(request.Scope);
        }
        catch (ArgumentException exception)
        {
            logger.LogWarning(
                exception,
                "Kafka snapshot request topic {Topic} delivered an invalid scope or entity id. The offset will be committed.",
                Topic);
            return KafkaCommitDecision.Commit;
        }

        if (!string.Equals(request.Scope, scope, StringComparison.Ordinal))
        {
            logger.LogWarning(
                "Kafka snapshot request for scope {RequestScope} reached binding for {Scope}; the offset will be committed.",
                request.Scope,
                scope);
            return KafkaCommitDecision.Commit;
        }

        try
        {
            var snapshot = await services.GetRequiredService<TSource>()
                .LoadAsync(request.EntityId, cancellationToken)
                .ConfigureAwait(false);
            if (snapshot is null)
            {
                logger.LogDebug(
                    "No initial snapshot exists for {Scope} entity {EntityId}.",
                    scope,
                    request.EntityId);
                return KafkaCommitDecision.Commit;
            }

            if (snapshot.Payload is null)
            {
                logger.LogError(
                    "Snapshot source for {Scope} entity {EntityId} returned a null payload. The request will be committed.",
                    scope,
                    request.EntityId);
                return KafkaCommitDecision.Commit;
            }

            await services.GetRequiredService<IScopedEventPublisher>()
                .PublishAsync(
                    new PublishEntityEventRequest<TPayload>(
                        request.EntityId,
                        scope,
                        eventTopic,
                        snapshot.Payload,
                        snapshot.OccurredAtUtc),
                    cancellationToken)
                .ConfigureAwait(false);
            return KafkaCommitDecision.Commit;
        }
        catch (Exception exception) when (exception is not OperationCanceledException)
        {
            logger.LogError(
                exception,
                "Snapshot request for {Scope} entity {EntityId} was not processed. The offset stays open.",
                scope,
                request.EntityId);
            await ScopedDataSyncErrorNotifications.NotifyAsync(
                errors,
                logger,
                new ScopedDataSyncFailure(
                    ScopedDataSyncFailureKind.KafkaMessageRetrying,
                    scope,
                    request.EntityId,
                    "kafka.snapshot_request",
                    exception),
                cancellationToken).ConfigureAwait(false);
            return KafkaCommitDecision.Retry;
        }
    }

    private static KafkaSnapshotRequestPublisher.KafkaSnapshotRequest? Deserialize(string? value)
    {
        if (string.IsNullOrWhiteSpace(value))
        {
            return null;
        }

        try
        {
            return JsonSerializer.Deserialize<KafkaSnapshotRequestPublisher.KafkaSnapshotRequest>(value, JsonOptions);
        }
        catch (JsonException)
        {
            return null;
        }
    }
}
