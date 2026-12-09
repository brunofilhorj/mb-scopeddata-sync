using MB.ScopedDataSync.Consumer.DependencyInjection;
using MB.ScopedDataSync.Messaging.Aws.Dispatch;
using MB.ScopedDataSync.Messaging.Aws.Hosting;
using MB.ScopedDataSync.Messaging.Aws.Projection;
using MB.ScopedDataSync.Messaging.Aws.Publishing;
using MB.ScopedDataSync.Producer.Publishing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;

namespace MB.ScopedDataSync.Messaging.Aws.DependencyInjection;

public static class SnsSnapshotExtensions
{
    /// <summary>
    /// Habilita pedidos SNS quando a leitura está Missing. Sem esta chamada, a leitura
    /// preserva o comportamento padrão e não publica pedidos. O argumento é o ARN do tópico de pedidos.
    /// </summary>
    public static ScopedDataSyncBuilder<TPayload> RequestSnapshotOnMissing<TPayload>(
        this ScopedDataSyncBuilder<TPayload> builder,
        string requestTopicArn,
        Action<MissingSnapshotOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        var topicArn = AwsResourceNames.RequireTopicArn(requestTopicArn, nameof(requestTopicArn));
        return builder.UseMissingSnapshotRequester(
            serviceProvider => new SnsMissingSnapshotRequester(
                serviceProvider.GetRequiredService<ISnsSnapshotRequestPublisher>(),
                topicArn),
            configure);
    }

    /// <summary>
    /// Registra a fonte autoritativa consumida pelo worker de pedidos de snapshot do produtor.
    /// A fila informada é a assinante do tópico SNS de pedidos. O evento de resposta volta pelo ARN do escopo.
    /// </summary>
    public static IServiceCollection AddScopedDataSyncSnsSnapshotSource<TPayload, TSource>(
        this IServiceCollection services,
        string scope,
        string eventTopicArn,
        string requestQueueUrl)
        where TSource : class, IScopedDataSyncSnapshotSource<TPayload>
    {
        ArgumentNullException.ThrowIfNull(services);
        SyncNameRules.ThrowIfInvalidScope(scope);
        var topicArn = AwsResourceNames.RequireTopicArn(eventTopicArn, nameof(eventTopicArn));
        var queueUrl = AwsResourceNames.RequireQueueUrl(requestQueueUrl, nameof(requestQueueUrl));

        services.TryAddScoped<TSource>();
        services.AddSingleton<ISqsQueueBinding>(
            new SnsSnapshotRequestBinding<TPayload, TSource>(queueUrl, scope, topicArn));
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, SqsSubscriptionGuard>());
        services.TryAddEnumerable(
            ServiceDescriptor.Singleton<IHostedService, SnsSnapshotSourceRegistrationGuard>());
        return services;
    }
}
