using MB.ScopedDataSync.Messaging.Aws.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace MB.ScopedDataSync.Messaging.Aws.Hosting;

/// <summary>
/// A mensagem só sai da fila depois de <see cref="SqsCommitDecision.Delete"/>.
/// <see cref="SqsCommitDecision.Retry"/> devolve a mensagem com um visibility timeout curto.
/// Cada fila roda no próprio loop. Falha de receive, delete ou visibility não encerra os outros.
/// </summary>
internal sealed class SqsDeliveryPump(
    ILogger logger,
    IScopedDataSyncErrorHandler errors,
    TimeProvider time,
    TimeSpan retryDelay)
{
    public async Task RunAsync(
        ISqsReceiver receiver,
        ScopedDataSyncSqsOptions options,
        IReadOnlyCollection<string> queueUrls,
        Func<string, string, CancellationToken, Task<SqsCommitDecision>> dispatch,
        CancellationToken cancellationToken)
    {
        var tasks = queueUrls.Select(queueUrl => RunQueueAsync(
            receiver,
            options,
            queueUrl,
            dispatch,
            cancellationToken)).ToArray();
        try
        {
            await Task.WhenAll(tasks).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
        }
    }

    private async Task RunQueueAsync(
        ISqsReceiver receiver,
        ScopedDataSyncSqsOptions options,
        string queueUrl,
        Func<string, string, CancellationToken, Task<SqsCommitDecision>> dispatch,
        CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            IReadOnlyList<SqsInboundMessage> messages;
            try
            {
                messages = await receiver.ReceiveAsync(queueUrl, options, cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception exception)
            {
                await ReportFaultAsync(queueUrl, "sqs.receive", exception, cancellationToken).ConfigureAwait(false);
                await DelayAsync(cancellationToken).ConfigureAwait(false);
                continue;
            }

            await Task.Yield();
            foreach (var message in messages)
            {
                if (cancellationToken.IsCancellationRequested)
                {
                    return;
                }

                SqsCommitDecision decision;
                try
                {
                    decision = await dispatch(queueUrl, message.Body, cancellationToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    return;
                }
                catch (Exception exception)
                {
                    await ReportFaultAsync(queueUrl, "sqs.dispatch", exception, cancellationToken).ConfigureAwait(false);
                    decision = SqsCommitDecision.Retry;
                }

                try
                {
                    if (decision == SqsCommitDecision.Delete)
                    {
                        await receiver.DeleteAsync(queueUrl, message.ReceiptHandle, cancellationToken)
                            .ConfigureAwait(false);
                    }
                    else
                    {
                        await receiver.ChangeVisibilityAsync(queueUrl, message.ReceiptHandle, retryDelay, cancellationToken)
                            .ConfigureAwait(false);
                    }
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    return;
                }
                catch (Exception exception)
                {
                    await ReportFaultAsync(
                        queueUrl,
                        decision == SqsCommitDecision.Delete ? "sqs.delete" : "sqs.visibility",
                        exception,
                        cancellationToken).ConfigureAwait(false);
                    await DelayAsync(cancellationToken).ConfigureAwait(false);
                }
            }
        }
    }

    private async Task DelayAsync(CancellationToken cancellationToken)
    {
        try
        {
            await Task.Delay(retryDelay, time, cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
        }
    }

    private async Task ReportFaultAsync(
        string queueUrl,
        string operation,
        Exception exception,
        CancellationToken cancellationToken)
    {
        logger.LogError(exception, "SQS consumer {Operation} failed for {QueueUrl}. The loop continues.", operation, queueUrl);
        await ScopedDataSyncErrorNotifications.NotifyAsync(
            errors,
            logger,
            new ScopedDataSyncFailure(
                ScopedDataSyncFailureKind.SqsConsumerFaulted,
                string.Empty,
                null,
                operation,
                exception),
            cancellationToken).ConfigureAwait(false);
    }
}
