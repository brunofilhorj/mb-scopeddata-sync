using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using MB.ScopedDataSync.Producer.Outbox;

namespace MB.ScopedDataSync.Messaging.Aws.Publishing;

internal static class SnsPublish
{
    private const int MaxMessageBytes = 256 * 1024;

    public static SnsOutboundMessage ForOutbox(OutboxKafkaMessage message)
    {
        ArgumentNullException.ThrowIfNull(message);
        if (!AwsResourceNames.IsSnsTopicArn(message.Topic))
        {
            throw new InvalidOperationException(
                "The outbox topic must be an SNS topic ARN (arn:aws:sns:region:account:name).");
        }

        if (string.IsNullOrEmpty(message.Value))
        {
            throw new InvalidOperationException("Refusing to publish an empty SNS message.");
        }

        if (Encoding.UTF8.GetByteCount(message.Value) > MaxMessageBytes)
        {
            throw new InvalidOperationException("SNS accepts at most 256 KB per message.");
        }

        return Create(message.Topic, message.Value, message.Key, deduplicationId: null, message.Headers);
    }

    public static SnsOutboundMessage Create(
        string topicArn,
        string body,
        string groupId,
        string? deduplicationId,
        IReadOnlyDictionary<string, string> attributes)
    {
        var fifo = AwsResourceNames.IsFifoTopic(topicArn);
        return new SnsOutboundMessage(
            topicArn,
            body,
            fifo ? groupId : null,
            fifo ? deduplicationId ?? DeduplicationId(body) : null,
            attributes);
    }

    private static string DeduplicationId(string body)
    {
        try
        {
            using var document = JsonDocument.Parse(body);
            if (document.RootElement.TryGetProperty("eventId", out var eventId)
                && eventId.ValueKind == JsonValueKind.String)
            {
                var value = eventId.GetString();
                if (!string.IsNullOrWhiteSpace(value) && value.Length <= 128)
                {
                    return value;
                }
            }
        }
        catch (JsonException)
        {
        }

        return Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(body))).ToLowerInvariant();
    }
}
