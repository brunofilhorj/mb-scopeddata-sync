using Amazon.SimpleNotificationService;
using Amazon.SimpleNotificationService.Model;

namespace MB.ScopedDataSync.Messaging.Aws.Publishing;

internal sealed class AmazonSnsPublishClient(IAmazonSimpleNotificationService sns) : ISnsPublishClient, IDisposable
{
    public async Task PublishAsync(SnsOutboundMessage message, CancellationToken cancellationToken)
    {
        var request = new PublishRequest
        {
            TopicArn = message.TopicArn,
            Message = message.Body,
            MessageGroupId = message.MessageGroupId,
            MessageDeduplicationId = message.MessageDeduplicationId,
            MessageAttributes = new Dictionary<string, MessageAttributeValue>(StringComparer.Ordinal)
        };
        foreach (var attribute in message.Attributes)
        {
            if (string.IsNullOrEmpty(attribute.Value))
            {
                continue;
            }

            request.MessageAttributes[attribute.Key] = new MessageAttributeValue
            {
                DataType = "String",
                StringValue = attribute.Value
            };
        }

        await sns.PublishAsync(request, cancellationToken).ConfigureAwait(false);
    }

    public void Dispose() => sns.Dispose();
}
