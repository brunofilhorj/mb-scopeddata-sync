using MB.ScopedDataSync.Messaging.Aws.DependencyInjection;

namespace MB.ScopedDataSync.Messaging.Aws.Hosting;

internal interface ISqsConsumerLoop
{
    Task RunAsync(
        ScopedDataSyncSqsOptions options,
        IReadOnlyCollection<string> queueUrls,
        Func<string, string, CancellationToken, Task<SqsCommitDecision>> dispatch,
        CancellationToken cancellationToken);
}
