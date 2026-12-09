using System.Text.Json;

namespace MB.ScopedDataSync.Messaging.Aws.Dispatch;

internal enum SnsDeliveryKind
{
    Empty = 0,
    Control = 1,
    Payload = 2
}

internal readonly record struct SnsDelivery(SnsDeliveryKind Kind, string? Payload, string? TopicArn);

internal static class SnsNotificationReader
{
    public static SnsDelivery Read(string? body)
    {
        if (string.IsNullOrWhiteSpace(body))
        {
            return new SnsDelivery(SnsDeliveryKind.Empty, null, null);
        }

        try
        {
            using var document = JsonDocument.Parse(body);
            var root = document.RootElement;
            if (root.ValueKind != JsonValueKind.Object
                || !root.TryGetProperty("Type", out var typeProperty)
                || typeProperty.ValueKind != JsonValueKind.String)
            {
                return new SnsDelivery(SnsDeliveryKind.Payload, body, null);
            }

            var type = typeProperty.GetString();
            if (type is "SubscriptionConfirmation" or "UnsubscribeConfirmation")
            {
                return new SnsDelivery(SnsDeliveryKind.Control, null, null);
            }

            if (!string.Equals(type, "Notification", StringComparison.Ordinal))
            {
                return new SnsDelivery(SnsDeliveryKind.Payload, body, null);
            }

            if (!root.TryGetProperty("Message", out var message) || message.ValueKind != JsonValueKind.String)
            {
                return new SnsDelivery(SnsDeliveryKind.Empty, null, null);
            }

            var payload = message.GetString();
            if (string.IsNullOrWhiteSpace(payload))
            {
                return new SnsDelivery(SnsDeliveryKind.Empty, null, null);
            }

            var topicArn = root.TryGetProperty("TopicArn", out var topic) && topic.ValueKind == JsonValueKind.String
                ? topic.GetString()
                : null;
            return new SnsDelivery(SnsDeliveryKind.Payload, payload, topicArn);
        }
        catch (JsonException)
        {
            return new SnsDelivery(SnsDeliveryKind.Payload, body, null);
        }
    }
}
