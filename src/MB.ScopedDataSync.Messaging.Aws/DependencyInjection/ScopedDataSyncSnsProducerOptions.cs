using Amazon.SimpleNotificationService;

namespace MB.ScopedDataSync.Messaging.Aws.DependencyInjection;

public sealed class ScopedDataSyncSnsProducerOptions
{
    /// <summary>Região do cliente SNS, como <c>us-east-1</c>.</summary>
    public string? Region { get; set; }

    /// <summary>
    /// Ajuste do cliente SNS, como a ServiceURL de um emulador.
    /// A região é reaplicada depois deste callback.
    /// </summary>
    public Action<AmazonSimpleNotificationServiceConfig>? Configure { get; set; }
}
