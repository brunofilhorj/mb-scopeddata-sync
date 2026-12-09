using MB.ScopedDataSync.Messaging.Aws.DependencyInjection;

namespace MB.ScopedDataSync.Messaging.Aws.Hosting;

internal sealed record SqsInboundMessage(string ReceiptHandle, string Body);

internal interface ISqsReceiver
{
    Task<IReadOnlyList<SqsInboundMessage>> ReceiveAsync(
        string queueUrl,
        ScopedDataSyncSqsOptions options,
        CancellationToken cancellationToken);

    Task DeleteAsync(string queueUrl, string receiptHandle, CancellationToken cancellationToken);

    Task ChangeVisibilityAsync(
        string queueUrl,
        string receiptHandle,
        TimeSpan visibility,
        CancellationToken cancellationToken);
}
