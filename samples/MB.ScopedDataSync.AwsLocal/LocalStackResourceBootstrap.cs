using Amazon.Runtime;
using Amazon.SimpleNotificationService;
using Amazon.SimpleNotificationService.Model;
using Amazon.SQS;
using Amazon.SQS.Model;
using Npgsql;

namespace MB.ScopedDataSync.AwsLocal;

/// <summary>
/// Garante Postgres, tópicos SNS, filas SQS e assinaturas no LocalStack antes do workload.
/// Complementa o script em <c>localstack/init-aws.sh</c> quando o volume não rodou.
/// </summary>
internal sealed class LocalStackResourceBootstrap(
    IConfiguration configuration,
    LocalStackReady ready,
    ILogger<LocalStackResourceBootstrap> logger) : IHostedService
{
    public async Task StartAsync(CancellationToken cancellationToken)
    {
        try
        {
            var region = configuration["Aws:Region"]
                ?? throw new InvalidOperationException("Aws:Region is required.");
            var serviceUrl = configuration["Aws:ServiceUrl"]
                ?? throw new InvalidOperationException("Aws:ServiceUrl is required.");
            var outboxConnection = configuration.GetConnectionString("EntityOutbox")
                ?? throw new InvalidOperationException("ConnectionStrings:EntityOutbox is required.");
            var eventsTopicName = TopicName(configuration["Aws:Topics:positions"]);
            var requestsTopicName = TopicName(configuration["Aws:Topics:positionsSnapshotRequests"]);
            var eventsQueueName = QueueName(configuration["Aws:Queues:positions"]);
            var requestsQueueName = QueueName(configuration["Aws:Queues:positionsSnapshotRequests"]);

            await WaitForPostgresAsync(outboxConnection, cancellationToken);

            var credentials = new BasicAWSCredentials("test", "test");
            using var sns = new AmazonSimpleNotificationServiceClient(
                credentials,
                new AmazonSimpleNotificationServiceConfig
                {
                    ServiceURL = serviceUrl,
                    AuthenticationRegion = region
                });
            using var sqs = new AmazonSQSClient(
                credentials,
                new AmazonSQSConfig
                {
                    ServiceURL = serviceUrl,
                    AuthenticationRegion = region
                });

            await WaitForLocalStackAsync(sns, cancellationToken);

            var eventsTopicArn = (await sns.CreateTopicAsync(eventsTopicName, cancellationToken)).TopicArn;
            var requestsTopicArn = (await sns.CreateTopicAsync(requestsTopicName, cancellationToken)).TopicArn;
            var eventsQueueUrl = (await sqs.CreateQueueAsync(eventsQueueName, cancellationToken)).QueueUrl;
            var requestsQueueUrl = (await sqs.CreateQueueAsync(requestsQueueName, cancellationToken)).QueueUrl;

            var eventsQueueArn = await QueueArnAsync(sqs, eventsQueueUrl, cancellationToken);
            var requestsQueueArn = await QueueArnAsync(sqs, requestsQueueUrl, cancellationToken);

            await AllowSnsAsync(sqs, eventsQueueUrl, eventsQueueArn, eventsTopicArn, cancellationToken);
            await AllowSnsAsync(sqs, requestsQueueUrl, requestsQueueArn, requestsTopicArn, cancellationToken);
            await EnsureSubscriptionAsync(sns, eventsTopicArn, eventsQueueArn, cancellationToken);
            await EnsureSubscriptionAsync(sns, requestsTopicArn, requestsQueueArn, cancellationToken);

            logger.LogInformation(
                "LocalStack SNS/SQS ready. eventsTopic={EventsTopic} requestsTopic={RequestsTopic} eventsQueue={EventsQueue} requestsQueue={RequestsQueue}",
                eventsTopicArn,
                requestsTopicArn,
                NormalizeQueueUrl(eventsQueueUrl, serviceUrl),
                NormalizeQueueUrl(requestsQueueUrl, serviceUrl));
            ready.MarkReady();
        }
        catch (Exception exception)
        {
            ready.MarkFailed(exception);
            throw;
        }
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    private static async Task WaitForPostgresAsync(string connectionString, CancellationToken cancellationToken)
    {
        Exception? last = null;
        for (var attempt = 0; attempt < 60; attempt++)
        {
            try
            {
                await using var connection = new NpgsqlConnection(connectionString);
                await connection.OpenAsync(cancellationToken);
                return;
            }
            catch (Exception exception) when (exception is not OperationCanceledException)
            {
                last = exception;
                await Task.Delay(TimeSpan.FromMilliseconds(500), cancellationToken);
            }
        }

        throw new InvalidOperationException(
            "Postgres did not become ready. Start docker compose first.",
            last);
    }

    private static async Task WaitForLocalStackAsync(
        IAmazonSimpleNotificationService sns,
        CancellationToken cancellationToken)
    {
        Exception? last = null;
        for (var attempt = 0; attempt < 60; attempt++)
        {
            try
            {
                await sns.ListTopicsAsync(cancellationToken);
                return;
            }
            catch (Exception exception) when (exception is not OperationCanceledException)
            {
                last = exception;
                await Task.Delay(TimeSpan.FromMilliseconds(500), cancellationToken);
            }
        }

        throw new InvalidOperationException(
            "LocalStack did not become ready. Start docker compose first.",
            last);
    }

    private static async Task<string> QueueArnAsync(
        IAmazonSQS sqs,
        string queueUrl,
        CancellationToken cancellationToken)
    {
        var response = await sqs.GetQueueAttributesAsync(
            new GetQueueAttributesRequest
            {
                QueueUrl = queueUrl,
                AttributeNames = ["QueueArn"]
            },
            cancellationToken);
        return response.Attributes["QueueArn"];
    }

    private static Task AllowSnsAsync(
        IAmazonSQS sqs,
        string queueUrl,
        string queueArn,
        string topicArn,
        CancellationToken cancellationToken)
    {
        var policy =
            "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Principal\":{\"Service\":\"sns.amazonaws.com\"},\"Action\":\"sqs:SendMessage\",\"Resource\":\""
            + queueArn
            + "\",\"Condition\":{\"ArnEquals\":{\"aws:SourceArn\":\""
            + topicArn
            + "\"}}}]}";
        return sqs.SetQueueAttributesAsync(
            new SetQueueAttributesRequest
            {
                QueueUrl = queueUrl,
                Attributes = new Dictionary<string, string>(StringComparer.Ordinal)
                {
                    ["Policy"] = policy
                }
            },
            cancellationToken);
    }

    private static async Task EnsureSubscriptionAsync(
        IAmazonSimpleNotificationService sns,
        string topicArn,
        string queueArn,
        CancellationToken cancellationToken)
    {
        var existing = await sns.ListSubscriptionsByTopicAsync(topicArn, cancellationToken);
        if (existing.Subscriptions.Any(subscription =>
                string.Equals(subscription.Endpoint, queueArn, StringComparison.Ordinal)))
        {
            return;
        }

        await sns.SubscribeAsync(
            new SubscribeRequest
            {
                TopicArn = topicArn,
                Protocol = "sqs",
                Endpoint = queueArn,
                Attributes = new Dictionary<string, string>(StringComparer.Ordinal)
                {
                    ["RawMessageDelivery"] = "false"
                }
            },
            cancellationToken);
    }

    private static string TopicName(string? topicArn)
    {
        if (string.IsNullOrWhiteSpace(topicArn))
        {
            throw new InvalidOperationException("SNS topic ARN is required in configuration.");
        }

        var parts = topicArn.Split(':');
        if (parts.Length != 6)
        {
            throw new InvalidOperationException($"Invalid SNS topic ARN: {topicArn}");
        }

        return parts[5];
    }

    private static string QueueName(string? queueUrl)
    {
        if (string.IsNullOrWhiteSpace(queueUrl)
            || !Uri.TryCreate(queueUrl, UriKind.Absolute, out var uri))
        {
            throw new InvalidOperationException("SQS queue URL is required in configuration.");
        }

        return uri.AbsolutePath.Trim('/').Split('/').Last();
    }

    private static string NormalizeQueueUrl(string queueUrl, string serviceUrl)
    {
        if (!Uri.TryCreate(queueUrl, UriKind.Absolute, out var created)
            || !Uri.TryCreate(serviceUrl, UriKind.Absolute, out var service))
        {
            return queueUrl;
        }

        var accountAndName = created.AbsolutePath.Trim('/');
        return $"{service.Scheme}://{service.Authority}/{accountAndName}";
    }
}
