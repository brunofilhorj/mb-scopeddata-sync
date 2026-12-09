using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace MB.ScopedDataSync.Messaging.Aws.Hosting;

internal sealed class SqsSubscriptionGuard(IServiceProvider services) : IHostedService
{
    public Task StartAsync(CancellationToken cancellationToken)
    {
        if (services.GetService<ISqsConsumerMarker>() is null)
        {
            throw new InvalidOperationException(
                "FromSqsQueue requires AddScopedDataSyncSqs. The consumer does not open a queue by itself.");
        }

        return Task.CompletedTask;
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}
