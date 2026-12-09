using Amazon.SQS;
using Amazon.SQS.Model;
using MB.ScopedDataSync.Messaging.Aws.DependencyInjection;

namespace MB.ScopedDataSync.Messaging.Aws.Hosting;

internal sealed class AmazonSqsReceiver(IAmazonSQS sqs) : ISqsReceiver
{
    public async Task<IReadOnlyList<SqsInboundMessage>> ReceiveAsync(
        string queueUrl,
        ScopedDataSyncSqsOptions options,
        CancellationToken cancellationToken)
    {
        var response = await sqs.ReceiveMessageAsync(
            new ReceiveMessageRequest
            {
                QueueUrl = queueUrl,
                MaxNumberOfMessages = options.MaxNumberOfMessages,
                WaitTimeSeconds = options.WaitTimeSeconds,
                VisibilityTimeout = options.VisibilityTimeoutSeconds
            },
            cancellationToken).ConfigureAwait(false);
        if (response.Messages is null || response.Messages.Count == 0)
        {
            return [];
        }

        var messages = new List<SqsInboundMessage>(response.Messages.Count);
        foreach (var message in response.Messages)
        {
            if (string.IsNullOrEmpty(message.ReceiptHandle))
            {
                continue;
            }

            messages.Add(new SqsInboundMessage(message.ReceiptHandle, message.Body ?? string.Empty));
        }

        return messages;
    }

    public Task DeleteAsync(string queueUrl, string receiptHandle, CancellationToken cancellationToken)
        => sqs.DeleteMessageAsync(queueUrl, receiptHandle, cancellationToken);

    public Task ChangeVisibilityAsync(
        string queueUrl,
        string receiptHandle,
        TimeSpan visibility,
        CancellationToken cancellationToken)
        => sqs.ChangeMessageVisibilityAsync(
            queueUrl,
            receiptHandle,
            VisibilitySeconds(visibility),
            cancellationToken);

    private static int VisibilitySeconds(TimeSpan visibility)
    {
        var seconds = (int)Math.Ceiling(visibility.TotalSeconds);
        if (seconds < 0)
        {
            return 0;
        }

        return Math.Min(seconds, 43_200);
    }
}
