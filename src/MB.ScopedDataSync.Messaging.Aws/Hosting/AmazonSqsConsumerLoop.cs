using MB.ScopedDataSync.Messaging.Aws.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace MB.ScopedDataSync.Messaging.Aws.Hosting;

internal sealed class AmazonSqsConsumerLoop(ILogger logger, IScopedDataSyncErrorHandler errors, TimeProvider time)
    : ISqsConsumerLoop
{
    private static readonly TimeSpan RetryDelay = TimeSpan.FromSeconds(1);

    public async Task RunAsync(
        ScopedDataSyncSqsOptions options,
        IReadOnlyCollection<string> queueUrls,
        Func<string, string, CancellationToken, Task<SqsCommitDecision>> dispatch,
        CancellationToken cancellationToken)
    {
        using var sqs = AwsClients.CreateSqs(options);
        var pump = new SqsDeliveryPump(logger, errors, time, RetryDelay);
        await pump.RunAsync(new AmazonSqsReceiver(sqs), options, queueUrls, dispatch, cancellationToken)
            .ConfigureAwait(false);
    }
}
