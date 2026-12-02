using MB.ScopedDataSync.Producer.Publishing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace MB.ScopedDataSync.Messaging.Kafka.Hosting;

internal sealed class KafkaSnapshotSourceRegistrationGuard(IServiceProvider services) : IHostedService
{
    public Task StartAsync(CancellationToken cancellationToken)
    {
        if (services.GetService<IScopedEventPublisher>() is null)
        {
            throw new InvalidOperationException(
                "AddScopedDataSyncKafkaSnapshotSource requires AddScopedDataSyncProducer.");
        }

        return Task.CompletedTask;
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}
