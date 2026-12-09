using Amazon.SimpleNotificationService;
using Amazon.SQS;

namespace MB.ScopedDataSync.Messaging.Aws.DependencyInjection;

public sealed class ScopedDataSyncSqsOptions
{
    /// <summary>Região dos clientes SQS e SNS, como <c>us-east-1</c>.</summary>
    public string? Region { get; set; }

    /// <summary>Long poll de cada fila. De 0 a 20 segundos. O padrão é 20.</summary>
    public int WaitTimeSeconds { get; set; } = 20;

    /// <summary>
    /// Tempo em que a mensagem fica invisível enquanto o apply corre.
    /// O padrão é 30 segundos e deve cobrir a gravação no cache ou no banco.
    /// </summary>
    public int VisibilityTimeoutSeconds { get; set; } = 30;

    /// <summary>Mensagens pedidas em cada receive. De 1 a 10. O padrão é 10.</summary>
    public int MaxNumberOfMessages { get; set; } = 10;

    /// <summary>
    /// Ajuste do cliente SQS, como a ServiceURL de um emulador.
    /// A região é reaplicada depois deste callback.
    /// </summary>
    public Action<AmazonSQSConfig>? ConfigureSqs { get; set; }

    /// <summary>
    /// Ajuste do cliente SNS que publica pedidos de snapshot.
    /// A região é reaplicada depois deste callback.
    /// </summary>
    public Action<AmazonSimpleNotificationServiceConfig>? ConfigureSns { get; set; }
}
