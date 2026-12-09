namespace MB.ScopedDataSync.Messaging.Aws.Publishing;

internal sealed record SnsOutboundMessage(
    string TopicArn,
    string Body,
    string? MessageGroupId,
    string? MessageDeduplicationId,
    IReadOnlyDictionary<string, string> Attributes);
