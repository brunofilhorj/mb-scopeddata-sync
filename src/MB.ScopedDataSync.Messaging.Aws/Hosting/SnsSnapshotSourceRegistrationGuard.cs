using MB.ScopedDataSync.Producer.Publishing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace MB.ScopedDataSync.Messaging.Aws.Hosting;

internal sealed class SnsSnapshotSourceRegistrationGuard(IServiceProvider services) : IHostedService
{
    public Task StartAsync(CancellationToken cancellationToken)
    {
        if (services.GetService<IScopedEventPublisher>() is null)
        {
            throw new InvalidOperationException(
                "AddScopedDataSyncSnsSnapshotSource requires AddScopedDataSyncProducer.");
        }

        if (services.GetService<ISqsConsumerMarker>() is null)
        {
            throw new InvalidOperationException(
                "AddScopedDataSyncSnsSnapshotSource requires AddScopedDataSyncSqs.");
        }

        return Task.CompletedTask;
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}
