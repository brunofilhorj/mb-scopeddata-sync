using Amazon;
using Amazon.SimpleNotificationService;
using Amazon.SQS;
using MB.ScopedDataSync.Messaging.Aws.DependencyInjection;

namespace MB.ScopedDataSync.Messaging.Aws;

internal static class AwsClients
{
    public static AmazonSimpleNotificationServiceClient CreateSns(ScopedDataSyncSnsProducerOptions options)
        => new(CreateSnsConfig(options.Region, options.Configure));

    public static AmazonSimpleNotificationServiceClient CreateSns(ScopedDataSyncSqsOptions options)
        => new(CreateSnsConfig(options.Region, options.ConfigureSns));

    public static AmazonSQSClient CreateSqs(ScopedDataSyncSqsOptions options)
        => new(CreateSqsConfig(options));

    internal static AmazonSimpleNotificationServiceConfig CreateSnsConfig(
        string? region,
        Action<AmazonSimpleNotificationServiceConfig>? configure)
    {
        var config = new AmazonSimpleNotificationServiceConfig();
        configure?.Invoke(config);
        ApplyRegion(config, region);
        return config;
    }

    internal static AmazonSQSConfig CreateSqsConfig(ScopedDataSyncSqsOptions options)
    {
        var config = new AmazonSQSConfig();
        options.ConfigureSqs?.Invoke(config);
        ApplyRegion(config, options.Region);
        return config;
    }

    private static void ApplyRegion(Amazon.Runtime.ClientConfig config, string? region)
    {
        var systemName = RequiredRegion(region);
        if (!string.IsNullOrEmpty(config.ServiceURL))
        {
            config.AuthenticationRegion = systemName;
            return;
        }

        config.RegionEndpoint = RegionEndpoint.GetBySystemName(systemName);
    }

    private static string RequiredRegion(string? region)
    {
        if (string.IsNullOrWhiteSpace(region))
        {
            throw new InvalidOperationException("AWS messaging requires Region.");
        }

        return region.Trim();
    }
}
