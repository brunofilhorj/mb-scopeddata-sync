using MB.ScopedDataSync.Encryption;
using MB.ScopedDataSync.Messaging.Aws.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace MB.ScopedDataSync.Messaging.Aws.Dispatch;

internal interface ISqsQueueBinding
{
    string QueueUrl { get; }

    Task<SqsCommitDecision> HandleAsync(
        IServiceProvider services,
        string? body,
        CancellationToken cancellationToken);
}

internal sealed class SqsQueueBinding<TPayload>(string queueUrl, string scope) : ISqsQueueBinding
{
    public string QueueUrl { get; } = queueUrl;

    public async Task<SqsCommitDecision> HandleAsync(
        IServiceProvider services,
        string? body,
        CancellationToken cancellationToken)
    {
        var logger = services.GetService<ILoggerFactory>()?.CreateLogger<SqsQueueBinding<TPayload>>()
            ?? NullLogger<SqsQueueBinding<TPayload>>.Instance;
        var errors = services.GetService<IScopedDataSyncErrorHandler>() ?? NullScopedDataSyncErrorHandler.Instance;
        var delivery = SnsNotificationReader.Read(body);
        if (delivery.Kind == SnsDeliveryKind.Control)
        {
            logger.LogWarning(
                "SQS queue {QueueUrl} delivered an SNS subscription control message. It will be deleted.",
                QueueUrl);
            return SqsCommitDecision.Delete;
        }

        if (delivery.Kind == SnsDeliveryKind.Empty || string.IsNullOrWhiteSpace(delivery.Payload))
        {
            logger.LogWarning(
                "SQS queue {QueueUrl} delivered an empty value. The message will be deleted.",
                QueueUrl);
            return SqsCommitDecision.Delete;
        }

        var topicArn = delivery.TopicArn ?? string.Empty;
        ScopedEventEnvelope<TPayload> envelope;
        try
        {
            envelope = await SnsEnvelopeReader.ReadAsync<TPayload>(
                delivery.Payload,
                topicArn,
                services.GetService<ScopedPayloadCryptography>(),
                cancellationToken).ConfigureAwait(false);
        }
        catch (PayloadKeyProviderException exception)
        {
            return await RetryAsync(
                logger,
                errors,
                SnsEnvelopeReader.TryReadEntityId(delivery.Payload),
                exception,
                cancellationToken).ConfigureAwait(false);
        }
        catch (Exception exception) when (exception is not OperationCanceledException)
        {
            return await RejectAsync(
                services,
                logger,
                errors,
                SnsEnvelopeReader.TryReadEntityId(delivery.Payload),
                exception,
                cancellationToken).ConfigureAwait(false);
        }

        if (envelope.Version <= 0)
        {
            return await RejectAsync(
                services,
                logger,
                errors,
                envelope.EntityId,
                new ArgumentOutOfRangeException(nameof(envelope), envelope.Version, "Version must be greater than zero."),
                cancellationToken).ConfigureAwait(false);
        }

        if (!string.Equals(envelope.Scope, scope, StringComparison.Ordinal))
        {
            return await RejectAsync(
                services,
                logger,
                errors,
                envelope.EntityId,
                new InvalidOperationException(
                    $"The event scope '{envelope.Scope}' does not match the registered scope '{scope}'."),
                cancellationToken).ConfigureAwait(false);
        }

        try
        {
            await services.GetRequiredEventConsumerUpdater<TPayload>()
                .ApplyEventAsync(envelope, cancellationToken)
                .ConfigureAwait(false);
            return SqsCommitDecision.Delete;
        }
        catch (Exception exception) when (exception is not OperationCanceledException)
        {
            logger.LogError(
                exception,
                "SQS queue {QueueUrl} for {EntityId} was not stored. The message stays in the queue.",
                QueueUrl,
                envelope.EntityId);
            await ScopedDataSyncErrorNotifications.NotifyAsync(
                errors,
                logger,
                new ScopedDataSyncFailure(
                    ScopedDataSyncFailureKind.SqsMessageRetrying,
                    scope,
                    envelope.EntityId,
                    "sqs.apply",
                    exception),
                cancellationToken).ConfigureAwait(false);
            return SqsCommitDecision.Retry;
        }
    }

    private async Task<SqsCommitDecision> RetryAsync(
        ILogger logger,
        IScopedDataSyncErrorHandler errors,
        string? entityId,
        Exception exception,
        CancellationToken cancellationToken)
    {
        logger.LogError(exception, "SQS queue {QueueUrl} could not decrypt the payload. The message stays in the queue.", QueueUrl);
        await ScopedDataSyncErrorNotifications.NotifyAsync(
            errors,
            logger,
            new ScopedDataSyncFailure(
                ScopedDataSyncFailureKind.SqsMessageRetrying,
                scope,
                entityId ?? "unknown",
                "sqs.decrypt",
                exception),
            cancellationToken).ConfigureAwait(false);
        return SqsCommitDecision.Retry;
    }

    private async Task<SqsCommitDecision> RejectAsync(
        IServiceProvider services,
        ILogger logger,
        IScopedDataSyncErrorHandler errors,
        string? entityId,
        Exception exception,
        CancellationToken cancellationToken)
    {
        if (entityId is not null)
        {
            try
            {
                var reason = string.IsNullOrWhiteSpace(exception.Message)
                    ? "The SNS payload was rejected."
                    : exception.Message;
                var time = services.GetService<TimeProvider>() ?? TimeProvider.System;
                await services.GetRequiredEventConsumerUpdater<TPayload>()
                    .RecordSyncFailureAsync(
                        new SyncFailure(entityId, reason, time.GetUtcNow()),
                        cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (Exception recordException) when (recordException is not OperationCanceledException)
            {
                logger.LogError(
                    recordException,
                    "SQS queue {QueueUrl} for {EntityId} was rejected and the failure record was not stored. The message stays in the queue.",
                    QueueUrl,
                    entityId);
                await ScopedDataSyncErrorNotifications.NotifyAsync(
                    errors,
                    logger,
                    new ScopedDataSyncFailure(
                        ScopedDataSyncFailureKind.SqsMessageRetrying,
                        scope,
                        entityId,
                        "sqs.record_failure",
                        recordException),
                    cancellationToken).ConfigureAwait(false);
                return SqsCommitDecision.Retry;
            }
        }

        logger.LogWarning(
            exception,
            "SQS queue {QueueUrl} was rejected. The message will be deleted.",
            QueueUrl);
        return SqsCommitDecision.Delete;
    }
}
