using MB.ScopedDataSync.Abstractions.Errors;
using MB.ScopedDataSync.Messaging.Aws.DependencyInjection;
using MB.ScopedDataSync.Messaging.Aws.Hosting;
using MB.ScopedDataSync.Tests.Support;
using Microsoft.Extensions.Logging.Abstractions;

namespace MB.ScopedDataSync.Tests.Messaging;

public class SqsDeliveryPumpTests
{
    [Fact]
    public async Task Retry_returns_one_queue_message_and_the_other_is_deleted()
    {
        using var cancellation = new CancellationTokenSource();
        var delivery = new ScriptedSqsReceiver(cancellation);
        delivery.Enqueue("https://sqs.example/positions", new SqsInboundMessage("r-1", "{}"));
        delivery.Enqueue("https://sqs.example/profile", new SqsInboundMessage("r-2", "{}"));
        var pump = new SqsDeliveryPump(
            NullLogger.Instance,
            NullScopedDataSyncErrorHandler.Instance,
            TimeProvider.System,
            TimeSpan.Zero);

        await pump.RunAsync(
            delivery,
            new ScopedDataSyncSqsOptions { Region = "us-east-1" },
            ["https://sqs.example/positions", "https://sqs.example/profile"],
            (queue, _, _) => Task.FromResult(
                queue.EndsWith("positions", StringComparison.Ordinal)
                    ? SqsCommitDecision.Retry
                    : SqsCommitDecision.Delete),
            cancellation.Token);

        Assert.Contains("visibility:https://sqs.example/positions:r-1:0", delivery.Events);
        Assert.Contains("delete:https://sqs.example/profile:r-2", delivery.Events);
    }

    [Fact]
    public async Task Receive_failure_keeps_the_loop_alive_and_notifies()
    {
        using var cancellation = new CancellationTokenSource();
        var delivery = new ScriptedSqsReceiver(cancellation);
        delivery.EnqueueThrow("https://sqs.example/profile", new IOException("queue down"));
        delivery.Enqueue("https://sqs.example/profile", new SqsInboundMessage("r-9", "{}"));
        var handler = new RecordingErrorHandler { Throw = new InvalidOperationException("handler down") };
        var pump = new SqsDeliveryPump(NullLogger.Instance, handler, TimeProvider.System, TimeSpan.Zero);

        await pump.RunAsync(
            delivery,
            new ScopedDataSyncSqsOptions { Region = "us-east-1" },
            ["https://sqs.example/profile"],
            (_, _, _) => Task.FromResult(SqsCommitDecision.Delete),
            cancellation.Token);

        var failure = Assert.Single(handler.Failures);
        Assert.Equal(ScopedDataSyncFailureKind.SqsConsumerFaulted, failure.Kind);
        Assert.Equal("sqs.receive", failure.Operation);
        Assert.Equal(["delete:https://sqs.example/profile:r-9"], delivery.Events);
    }

    private sealed class ScriptedSqsReceiver(CancellationTokenSource cancellation) : ISqsReceiver
    {
        private readonly Dictionary<string, Queue<Func<IReadOnlyList<SqsInboundMessage>>>> _queues = new(StringComparer.Ordinal);
        private readonly HashSet<string> _idle = new(StringComparer.Ordinal);

        public List<string> Events { get; } = [];

        public void Enqueue(string queueUrl, params SqsInboundMessage[] messages)
        {
            QueueOf(queueUrl).Enqueue(() => messages);
        }

        public void EnqueueThrow(string queueUrl, Exception exception)
        {
            QueueOf(queueUrl).Enqueue(() => throw exception);
        }

        public Task<IReadOnlyList<SqsInboundMessage>> ReceiveAsync(
            string queueUrl,
            ScopedDataSyncSqsOptions options,
            CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var queue = QueueOf(queueUrl);
            if (queue.Count > 0)
            {
                return Task.FromResult(queue.Dequeue()());
            }

            lock (_idle)
            {
                _idle.Add(queueUrl);
                if (_queues.Keys.All(_idle.Contains))
                {
                    cancellation.Cancel();
                }
            }

            cancellationToken.ThrowIfCancellationRequested();
            return Task.FromResult<IReadOnlyList<SqsInboundMessage>>([]);
        }

        public Task DeleteAsync(string queueUrl, string receiptHandle, CancellationToken cancellationToken)
        {
            Events.Add($"delete:{queueUrl}:{receiptHandle}");
            return Task.CompletedTask;
        }

        public Task ChangeVisibilityAsync(
            string queueUrl,
            string receiptHandle,
            TimeSpan visibility,
            CancellationToken cancellationToken)
        {
            Events.Add($"visibility:{queueUrl}:{receiptHandle}:{(int)visibility.TotalSeconds}");
            return Task.CompletedTask;
        }

        private Queue<Func<IReadOnlyList<SqsInboundMessage>>> QueueOf(string queueUrl)
        {
            if (!_queues.TryGetValue(queueUrl, out var queue))
            {
                queue = new Queue<Func<IReadOnlyList<SqsInboundMessage>>>();
                _queues.Add(queueUrl, queue);
            }

            return queue;
        }
    }
}
