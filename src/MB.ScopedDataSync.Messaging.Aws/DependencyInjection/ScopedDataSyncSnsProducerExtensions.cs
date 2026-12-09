using MB.ScopedDataSync.Messaging.Aws.Hosting;
using MB.ScopedDataSync.Messaging.Aws.Publishing;
using MB.ScopedDataSync.Producer.Outbox;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace MB.ScopedDataSync.Messaging.Aws.DependencyInjection;

public static class ScopedDataSyncSnsProducerExtensions
{
    /// <summary>
    /// Registra o cliente SNS de <c>IOutboxKafkaPublisher</c>.
    /// O tópico da outbox é o ARN do SNS. O valor sai de <c>OutboxKafkaMessage</c> sem converter <c>[]</c> em null.
    /// Tópico FIFO recebe <c>MessageGroupId</c> igual ao <c>entityId</c> e deduplicação estável pelo <c>eventId</c>.
    /// Um <c>IOutboxKafkaPublisher</c> já registrado, ou uma segunda chamada, falha na composição.
    /// </summary>
    public static IServiceCollection AddScopedDataSyncSnsProducer(
        this IServiceCollection services,
        Action<ScopedDataSyncSnsProducerOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);
        if (services.Any(descriptor => descriptor.ServiceType == typeof(ISnsProducerMarker)))
        {
            throw new InvalidOperationException("SNS producer is already registered.");
        }

        if (services.Any(descriptor => descriptor.ServiceType == typeof(IOutboxKafkaPublisher)))
        {
            throw new InvalidOperationException(
                "IOutboxKafkaPublisher is already registered. AddScopedDataSyncSnsProducer registers the SNS client.");
        }

        var options = new ScopedDataSyncSnsProducerOptions();
        configure(options);
        if (string.IsNullOrWhiteSpace(options.Region))
        {
            throw new InvalidOperationException("SNS producer requires Region.");
        }

        services.AddSingleton<ISnsProducerMarker, SnsProducerMarker>();
        services.AddSingleton<IOutboxKafkaPublisher>(_ => new SnsOutboxPublisher(options));
        services.AddSingleton<IHostedService>(serviceProvider =>
            new SnsProducerRegistrationGuard(serviceProvider.GetServices<IOutboxKafkaPublisher>()));
        return services;
    }

    private sealed class SnsProducerMarker : ISnsProducerMarker;
}
