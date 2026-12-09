namespace MB.ScopedDataSync.Messaging.Aws;

internal static class AwsResourceNames
{
    public static string RequireQueueUrl(string queueUrl, string parameterName)
    {
        if (string.IsNullOrWhiteSpace(queueUrl)
            || queueUrl.AsSpan().ContainsAny("{} \t\r\n")
            || !Uri.TryCreate(queueUrl.Trim(), UriKind.Absolute, out var uri)
            || (uri.Scheme != Uri.UriSchemeHttps && uri.Scheme != Uri.UriSchemeHttp))
        {
            throw new ArgumentException(
                "An SQS queue URL is required and must be an absolute http or https URL without braces or whitespace.",
                parameterName);
        }

        return queueUrl.Trim();
    }

    public static string RequireTopicArn(string? topicArn, string parameterName)
    {
        var value = topicArn?.Trim() ?? string.Empty;
        if (!IsSnsTopicArn(value))
        {
            throw new ArgumentException(
                "An SNS topic ARN is required (arn:aws:sns:region:account:name).",
                parameterName);
        }

        return value;
    }

    public static bool IsSnsTopicArn(string value)
    {
        if (string.IsNullOrWhiteSpace(value) || value.AsSpan().ContainsAny(" \t\r\n"))
        {
            return false;
        }

        var parts = value.Split(':');
        return parts.Length == 6
            && string.Equals(parts[0], "arn", StringComparison.Ordinal)
            && parts[1].StartsWith("aws", StringComparison.Ordinal)
            && string.Equals(parts[2], "sns", StringComparison.Ordinal)
            && parts[3].Length > 0
            && parts[4].Length > 0
            && parts[5].Length > 0;
    }

    public static bool IsFifoTopic(string topicArn)
        => topicArn.EndsWith(".fifo", StringComparison.Ordinal);
}
