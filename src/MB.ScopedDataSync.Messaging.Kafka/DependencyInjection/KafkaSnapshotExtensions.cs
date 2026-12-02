using MB.ScopedDataSync.Consumer.DependencyInjection;
using MB.ScopedDataSync.Messaging.Kafka.Dispatch;
using MB.ScopedDataSync.Messaging.Kafka.Hosting;
using MB.ScopedDataSync.Messaging.Kafka.Projection;
using MB.ScopedDataSync.Messaging.Kafka.Publishing;
using MB.ScopedDataSync.Producer.Publishing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;

namespace MB.ScopedDataSync.Messaging.Kafka.DependencyInjection;

public static class KafkaSnapshotExtensions
{
    /// <summary>
    /// Habilita pedidos Kafka quando a leitura está Missing. Sem esta chamada, a leitura
    /// preserva o comportamento padrão e não publica pedidos.
    /// </summary>
    public static ScopedDataSyncBuilder<TPayload> RequestSnapshotOnMissing<TPayload>(
        this ScopedDataSyncBuilder<TPayload> builder,
        string requestTopic,
        Action<MissingSnapshotOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ValidateTopic(requestTopic, nameof(requestTopic));

        return builder.UseMissingSnapshotRequester(
            serviceProvider => new KafkaMissingSnapshotRequester(
                serviceProvider.GetRequiredService<IKafkaSnapshotRequestPublisher>(),
                requestTopic.Trim()),
            configure);
    }

    /// <summary>
    /// Registra a fonte autoritativa consumida pelo worker de pedidos de snapshot do produtor.
    /// </summary>
    public static IServiceCollection AddScopedDataSyncKafkaSnapshotSource<TPayload, TSource>(
        this IServiceCollection services,
        string scope,
        string eventTopic,
        string requestTopic)
        where TSource : class, IScopedDataSyncSnapshotSource<TPayload>
    {
        ArgumentNullException.ThrowIfNull(services);
        SyncNameRules.ThrowIfInvalidScope(scope);
        ValidateTopic(eventTopic, nameof(eventTopic));
        ValidateTopic(requestTopic, nameof(requestTopic));

        services.TryAddScoped<TSource>();
        services.AddSingleton<IKafkaTopicBinding>(
            new KafkaSnapshotRequestBinding<TPayload, TSource>(
                requestTopic.Trim(),
                scope,
                eventTopic.Trim()));
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, KafkaSubscriptionGuard>());
        services.TryAddEnumerable(
            ServiceDescriptor.Singleton<IHostedService, KafkaSnapshotSourceRegistrationGuard>());
        return services;
    }

    private static void ValidateTopic(string topic, string parameterName)
    {
        if (string.IsNullOrWhiteSpace(topic) || topic.AsSpan().ContainsAny("{} \t\r\n"))
        {
            throw new ArgumentException(
                "A Kafka topic is required and cannot contain braces or whitespace.",
                parameterName);
        }
    }
}
