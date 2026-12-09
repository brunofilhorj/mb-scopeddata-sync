using Amazon;
using MB.ScopedDataSync.Messaging.Aws;
using MB.ScopedDataSync.Messaging.Aws.DependencyInjection;
using MB.ScopedDataSync.Messaging.Aws.Hosting;
using MB.ScopedDataSync.Messaging.Aws.Publishing;
using MB.ScopedDataSync.Producer.Outbox;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace MB.ScopedDataSync.Tests.Messaging;

public class SnsPublisherTests
{
    private const string Topic = "arn:aws:sns:us-east-1:123456789012:entity-positions";
    private const string FifoTopic = "arn:aws:sns:us-east-1:123456789012:entity-positions.fifo";

    [Fact]
    public async Task Standard_topic_publishes_the_outbox_body_and_attributes()
    {
        var client = new RecordingSnsClient();
        var publisher = new SnsOutboxPublisher(client);
        var body = """{"eventId":"2f0c1c0a-1b2c-4d5e-8f90-aabbccddeeff","entityId":"inv-1","payload":[]}""";

        await publisher.PublishAsync(
            new OutboxKafkaMessage(
                Topic,
                "inv-1",
                body,
                new Dictionary<string, string>(StringComparer.Ordinal)
                {
                    ["entity-id"] = "inv-1",
                    ["scope"] = "positions",
                    ["version"] = "3"
                }),
            CancellationToken.None);

        var published = Assert.Single(client.Messages);
        Assert.Equal(Topic, published.TopicArn);
        Assert.Equal(body, published.Body);
        Assert.Null(published.MessageGroupId);
        Assert.Null(published.MessageDeduplicationId);
        Assert.Equal("inv-1", published.Attributes["entity-id"]);
        Assert.Equal("3", published.Attributes["version"]);
    }

    [Fact]
    public void Fifo_topic_groups_by_entity_and_deduplicates_on_the_event_id()
    {
        var message = SnsPublish.ForOutbox(new OutboxKafkaMessage(
            FifoTopic,
            "inv-1",
            """{"eventId":"2f0c1c0a-1b2c-4d5e-8f90-aabbccddeeff","payload":[]}""",
            new Dictionary<string, string>()));

        Assert.Equal("inv-1", message.MessageGroupId);
        Assert.Equal("2f0c1c0a-1b2c-4d5e-8f90-aabbccddeeff", message.MessageDeduplicationId);
    }

    [Fact]
    public void A_topic_that_is_not_an_sns_arn_is_refused()
    {
        var exception = Assert.Throws<InvalidOperationException>(() =>
            SnsPublish.ForOutbox(new OutboxKafkaMessage(
                "entity.positions",
                "inv-1",
                """{"payload":[]}""",
                new Dictionary<string, string>())));

        Assert.Contains("SNS topic ARN", exception.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Region_stays_after_the_client_callback()
    {
        var config = AwsClients.CreateSnsConfig("us-east-1", sns =>
        {
            sns.RegionEndpoint = RegionEndpoint.SAEast1;
        });

        Assert.Equal("us-east-1", config.RegionEndpoint.SystemName);
    }

    [Fact]
    public void Service_url_keeps_the_configured_region_for_signing()
    {
        var config = AwsClients.CreateSqsConfig(new ScopedDataSyncSqsOptions
        {
            Region = "us-east-1",
            ConfigureSqs = sqs => sqs.ServiceURL = "http://localhost:4566"
        });

        Assert.StartsWith("http://localhost:4566", config.ServiceURL, StringComparison.Ordinal);
        Assert.Equal("us-east-1", config.AuthenticationRegion);
    }

    [Fact]
    public void Sns_producer_registration_rejects_a_missing_region_and_a_second_publisher()
    {
        var missing = Assert.Throws<InvalidOperationException>(() =>
            new ServiceCollection().AddScopedDataSyncSnsProducer(_ => { }));
        var services = new ServiceCollection();
        services.AddSingleton<IOutboxKafkaPublisher>(new IdleOutboxPublisher());
        var duplicate = Assert.Throws<InvalidOperationException>(() =>
            services.AddScopedDataSyncSnsProducer(aws => aws.Region = "us-east-1"));

        Assert.Contains("Region", missing.Message, StringComparison.Ordinal);
        Assert.Contains("already registered", duplicate.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task A_publisher_added_after_the_sns_producer_fails_when_the_host_starts()
    {
        var services = new ServiceCollection();
        services.AddScopedDataSyncSnsProducer(aws => aws.Region = "us-east-1");
        services.AddSingleton<IOutboxKafkaPublisher>(new IdleOutboxPublisher());
        await using var provider = services.BuildServiceProvider();
        var guard = Assert.Single(provider.GetServices<IHostedService>().OfType<SnsProducerRegistrationGuard>());

        await Assert.ThrowsAsync<InvalidOperationException>(() => guard.StartAsync(CancellationToken.None));
    }

    private sealed class RecordingSnsClient : ISnsPublishClient
    {
        public List<SnsOutboundMessage> Messages { get; } = [];

        public Task PublishAsync(SnsOutboundMessage message, CancellationToken cancellationToken)
        {
            Messages.Add(message);
            return Task.CompletedTask;
        }
    }

    private sealed class IdleOutboxPublisher : IOutboxKafkaPublisher
    {
        public Task PublishAsync(OutboxKafkaMessage message, CancellationToken cancellationToken)
            => Task.CompletedTask;
    }
}
