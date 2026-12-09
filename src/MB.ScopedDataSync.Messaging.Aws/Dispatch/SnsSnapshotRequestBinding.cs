using System.Text.Json;
using MB.ScopedDataSync.Messaging.Aws.Hosting;
using MB.ScopedDataSync.Messaging.Aws.Publishing;
using MB.ScopedDataSync.Producer.Publishing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace MB.ScopedDataSync.Messaging.Aws.Dispatch;

internal sealed class SnsSnapshotRequestBinding<TPayload, TSource>(
    string requestQueueUrl,
    string scope,
    string eventTopicArn) : ISqsQueueBinding
    where TSource : class, IScopedDataSyncSnapshotSource<TPayload>
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    public string QueueUrl { get; } = requestQueueUrl;

    public async Task<SqsCommitDecision> HandleAsync(
        IServiceProvider services,
        string? body,
        CancellationToken cancellationToken)
    {
        var logger = services.GetService<ILoggerFactory>()?.CreateLogger<SnsSnapshotRequestBinding<TPayload, TSource>>()
            ?? NullLogger<SnsSnapshotRequestBinding<TPayload, TSource>>.Instance;
        var errors = services.GetService<IScopedDataSyncErrorHandler>() ?? NullScopedDataSyncErrorHandler.Instance;
        var delivery = SnsNotificationReader.Read(body);
        if (delivery.Kind is SnsDeliveryKind.Control or SnsDeliveryKind.Empty)
        {
            logger.LogWarning(
                "SQS snapshot queue {QueueUrl} delivered an empty or control message. It will be deleted.",
                QueueUrl);
            return SqsCommitDecision.Delete;
        }

        var request = Deserialize(delivery.Payload);
        if (request is null)
        {
            logger.LogWarning(
                "SQS snapshot queue {QueueUrl} delivered an invalid request. The message will be deleted.",
                QueueUrl);
            return SqsCommitDecision.Delete;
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
                "SQS snapshot queue {QueueUrl} delivered an invalid scope or entity id. The message will be deleted.",
                QueueUrl);
            return SqsCommitDecision.Delete;
        }

        if (!string.Equals(request.Scope, scope, StringComparison.Ordinal))
        {
            logger.LogWarning(
                "SNS snapshot request for scope {RequestScope} reached binding for {Scope}. The message will be deleted.",
                request.Scope,
                scope);
            return SqsCommitDecision.Delete;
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
                return SqsCommitDecision.Delete;
            }

            if (snapshot.Payload is null)
            {
                logger.LogError(
                    "Snapshot source for {Scope} entity {EntityId} returned a null payload. The request will be deleted.",
                    scope,
                    request.EntityId);
                return SqsCommitDecision.Delete;
            }

            await services.GetRequiredService<IScopedEventPublisher>()
                .PublishAsync(
                    new PublishEntityEventRequest<TPayload>(
                        request.EntityId,
                        scope,
                        eventTopicArn,
                        snapshot.Payload,
                        snapshot.OccurredAtUtc),
                    cancellationToken)
                .ConfigureAwait(false);
            return SqsCommitDecision.Delete;
        }
        catch (Exception exception) when (exception is not OperationCanceledException)
        {
            logger.LogError(
                exception,
                "Snapshot request for {Scope} entity {EntityId} was not processed. The message stays in the queue.",
                scope,
                request.EntityId);
            await ScopedDataSyncErrorNotifications.NotifyAsync(
                errors,
                logger,
                new ScopedDataSyncFailure(
                    ScopedDataSyncFailureKind.SqsMessageRetrying,
                    scope,
                    request.EntityId,
                    "sqs.snapshot_request",
                    exception),
                cancellationToken).ConfigureAwait(false);
            return SqsCommitDecision.Retry;
        }
    }

    private static SnsSnapshotRequestPublisher.SnsSnapshotRequest? Deserialize(string? value)
    {
        if (string.IsNullOrWhiteSpace(value))
        {
            return null;
        }

        try
        {
            return JsonSerializer.Deserialize<SnsSnapshotRequestPublisher.SnsSnapshotRequest>(value, JsonOptions);
        }
        catch (JsonException)
        {
            return null;
        }
    }
}
