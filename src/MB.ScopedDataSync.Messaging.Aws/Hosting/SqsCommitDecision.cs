namespace MB.ScopedDataSync.Messaging.Aws.Hosting;

internal enum SqsCommitDecision
{
    Delete = 0,
    Retry = 1
}
