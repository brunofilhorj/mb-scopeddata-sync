using MB.ScopedDataSync.Messaging.Aws.Dispatch;
using MB.ScopedDataSync.Messaging.Aws.Hosting;
using MB.ScopedDataSync.Messaging.Aws.Publishing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace MB.ScopedDataSync.Messaging.Aws.DependencyInjection;

public static class ScopedDataSyncSqsExtensions
{
    /// <summary>
    /// Sobe um hosted service que lê as filas de <c>FromSqsQueue</c>.
    /// A fila é assinante de um tópico SNS. O corpo padrão é a notificação SNS, e o payload publicado
    /// está em <c>Message</c>. A ordem em relação a <c>AddScopedDataSync&lt;T&gt;</c> não importa.
    /// Descarte por versão apaga a mensagem. Falha ao gravar devolve só essa mensagem.
    /// Falha de receive, delete ou visibility mantém o processo no ar. Payload inválido registra falha de sync e apaga.
    /// </summary>
    public static IServiceCollection AddScopedDataSyncSqs(
        this IServiceCollection services,
        Action<ScopedDataSyncSqsOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);
        if (services.Any(descriptor => descriptor.ServiceType == typeof(ISqsConsumerMarker)))
        {
            throw new InvalidOperationException("SQS consumer is already registered.");
        }

        var options = new ScopedDataSyncSqsOptions();
        configure(options);
        if (string.IsNullOrWhiteSpace(options.Region))
        {
            throw new InvalidOperationException("SQS consumer requires Region.");
        }

        if (options.WaitTimeSeconds is < 0 or > 20)
        {
            throw new InvalidOperationException("SQS WaitTimeSeconds must be from 0 to 20.");
        }

        if (options.VisibilityTimeoutSeconds is < 0 or > 43_200)
        {
            throw new InvalidOperationException("SQS VisibilityTimeoutSeconds must be from 0 to 43200.");
        }

        if (options.MaxNumberOfMessages is < 1 or > 10)
        {
            throw new InvalidOperationException("SQS MaxNumberOfMessages must be from 1 to 10.");
        }

        services.AddSingleton<ISqsConsumerMarker>(new SqsConsumerMarker(options));
        services.AddSingleton<ISnsSnapshotRequestPublisher>(_ => new SnsSnapshotRequestPublisher(options));
        services.TryAddSingleton<IScopedDataSyncErrorHandler>(NullScopedDataSyncErrorHandler.Instance);
        services.TryAddSingleton(TimeProvider.System);
        services.TryAddSingleton<ISqsConsumerLoop>(serviceProvider => new AmazonSqsConsumerLoop(
            serviceProvider.GetService<ILoggerFactory>()?.CreateLogger<AmazonSqsConsumerLoop>()
                ?? NullLogger<AmazonSqsConsumerLoop>.Instance,
            serviceProvider.GetRequiredService<IScopedDataSyncErrorHandler>(),
            serviceProvider.GetRequiredService<TimeProvider>()));
        services.AddSingleton<IHostedService>(serviceProvider => new SqsConsumerHost(
            serviceProvider.GetRequiredService<IServiceScopeFactory>(),
            serviceProvider.GetRequiredService<ISqsConsumerMarker>(),
            serviceProvider.GetServices<ISqsQueueBinding>(),
            serviceProvider.GetRequiredService<ISqsConsumerLoop>()));
        return services;
    }
}
