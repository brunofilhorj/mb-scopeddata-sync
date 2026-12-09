using MB.ScopedDataSync.Messaging.Aws.Dispatch;
using MB.ScopedDataSync.Messaging.Aws.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;

namespace MB.ScopedDataSync.Messaging.Aws.DependencyInjection;

public static class SqsScopedDataSyncBuilderExtensions
{
    /// <summary>
    /// Liga este escopo a uma fila SQS assinante do tópico SNS daquele escopo.
    /// O hosted service de <c>AddScopedDataSyncSqs</c> lê a URL e aplica o envelope no updater deste <c>TPayload</c>.
    /// Um escopo aceita uma fila.
    /// </summary>
    public static ScopedDataSyncBuilder<TPayload> FromSqsQueue<TPayload>(
        this ScopedDataSyncBuilder<TPayload> builder,
        string queueUrl)
    {
        ArgumentNullException.ThrowIfNull(builder);
        var url = AwsResourceNames.RequireQueueUrl(queueUrl, nameof(queueUrl));
        return builder.UseEventSource((services, context) =>
        {
            if (services.Any(descriptor => descriptor.ImplementationInstance is SqsQueueBinding<TPayload>))
            {
                throw new InvalidOperationException(
                    $"SQS queue for {typeof(TPayload).Name} is already registered.");
            }

            services.AddSingleton<ISqsQueueBinding>(new SqsQueueBinding<TPayload>(url, context.Scope));
            services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, SqsSubscriptionGuard>());
        });
    }
}
