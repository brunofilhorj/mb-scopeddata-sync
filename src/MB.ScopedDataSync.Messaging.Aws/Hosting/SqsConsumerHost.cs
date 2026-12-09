using MB.ScopedDataSync.Messaging.Aws.DependencyInjection;
using MB.ScopedDataSync.Messaging.Aws.Dispatch;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace MB.ScopedDataSync.Messaging.Aws.Hosting;

internal interface ISqsConsumerMarker
{
    ScopedDataSyncSqsOptions Options { get; }
}

internal sealed class SqsConsumerMarker(ScopedDataSyncSqsOptions options) : ISqsConsumerMarker
{
    public ScopedDataSyncSqsOptions Options { get; } = options;
}

internal sealed class SqsConsumerHost(
    IServiceScopeFactory scopes,
    ISqsConsumerMarker marker,
    IEnumerable<ISqsQueueBinding> bindings,
    ISqsConsumerLoop loop) : BackgroundService
{
    private readonly IReadOnlyList<ISqsQueueBinding> _bindings = bindings.ToArray();

    protected override Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (_bindings.Count == 0)
        {
            throw new InvalidOperationException(
                "AddScopedDataSyncSqs requires at least one FromSqsQueue or AddScopedDataSyncSnsSnapshotSource.");
        }

        var duplicate = _bindings
            .GroupBy(binding => binding.QueueUrl, StringComparer.Ordinal)
            .FirstOrDefault(group => group.Count() > 1);
        if (duplicate is not null)
        {
            throw new InvalidOperationException($"SQS queue '{duplicate.Key}' is registered more than once.");
        }

        var queueUrls = _bindings.Select(binding => binding.QueueUrl).ToArray();
        return loop.RunAsync(
            marker.Options,
            queueUrls,
            (queueUrl, body, cancellationToken) => DispatchAsync(queueUrl, body, cancellationToken),
            stoppingToken);
    }

    private async Task<SqsCommitDecision> DispatchAsync(
        string queueUrl,
        string body,
        CancellationToken cancellationToken)
    {
        var binding = _bindings.First(candidate => string.Equals(candidate.QueueUrl, queueUrl, StringComparison.Ordinal));
        await using var scope = scopes.CreateAsyncScope();
        return await binding.HandleAsync(scope.ServiceProvider, body, cancellationToken).ConfigureAwait(false);
    }
}
