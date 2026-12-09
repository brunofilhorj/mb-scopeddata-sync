using MB.ScopedDataSync.AwsLocal;
using MB.ScopedDataSync.Caching.InMemory.DependencyInjection;
using MB.ScopedDataSync.Consumer.DependencyInjection;
using MB.ScopedDataSync.Messaging.Aws.DependencyInjection;
using MB.ScopedDataSync.Producer.DependencyInjection;

EnsureAwsDemoCredentials();

var builder = WebApplication.CreateBuilder(args);
builder.Logging.SetMinimumLevel(LogLevel.Information);

var region = builder.Configuration["Aws:Region"]
    ?? throw new InvalidOperationException("Aws:Region is required.");
var serviceUrl = builder.Configuration["Aws:ServiceUrl"]
    ?? throw new InvalidOperationException("Aws:ServiceUrl is required.");
var positionsTopic = builder.Configuration["Aws:Topics:positions"]
    ?? throw new InvalidOperationException("Aws:Topics:positions is required.");
var snapshotRequestTopic = builder.Configuration["Aws:Topics:positionsSnapshotRequests"]
    ?? throw new InvalidOperationException("Aws:Topics:positionsSnapshotRequests is required.");
var positionsQueue = builder.Configuration["Aws:Queues:positions"]
    ?? throw new InvalidOperationException("Aws:Queues:positions is required.");
var snapshotRequestQueue = builder.Configuration["Aws:Queues:positionsSnapshotRequests"]
    ?? throw new InvalidOperationException("Aws:Queues:positionsSnapshotRequests is required.");
var outboxConnection = builder.Configuration.GetConnectionString("EntityOutbox")
    ?? throw new InvalidOperationException("ConnectionStrings:EntityOutbox is required.");

builder.Services.AddSingleton<LocalStackReady>();
builder.Services.AddSingleton<AuthoritativePositionsStore>();
builder.Services.AddHostedService<LocalStackResourceBootstrap>();

builder.Services.AddScopedDataSyncProducer(options =>
{
    options.ConnectionString = outboxConnection;
    options.EnsureSchemaOnStartup = true;
});
builder.Services.AddScopedDataSyncSnsProducer(aws =>
{
    aws.Region = region;
    aws.Configure = config => config.ServiceURL = serviceUrl;
});
builder.Services.AddScopedDataSyncOutboxRelay(relay =>
{
    relay.BatchSize = 50;
    relay.IdleDelay = TimeSpan.FromMilliseconds(250);
});

builder.Services.AddScopedDataSyncSnsSnapshotSource<
    IReadOnlyList<PositionSnapshot>,
    PositionSnapshotSource>(
    scope: "positions",
    eventTopicArn: positionsTopic,
    requestQueueUrl: snapshotRequestQueue);

builder.Services.AddScopedDataSyncSqs(aws =>
{
    aws.Region = region;
    aws.WaitTimeSeconds = 1;
    aws.VisibilityTimeoutSeconds = 30;
    aws.ConfigureSqs = config => config.ServiceURL = serviceUrl;
    aws.ConfigureSns = config => config.ServiceURL = serviceUrl;
});

builder.Services.AddScopedDataSync<IReadOnlyList<PositionSnapshot>>(sync =>
{
    sync.WithScope("positions");
    sync.FromSqsQueue(positionsQueue);
    sync.RequestSnapshotOnMissing(
        snapshotRequestTopic,
        options =>
        {
            options.WaitTimeout = TimeSpan.FromSeconds(10);
            options.PollInterval = TimeSpan.FromMilliseconds(200);
        });
    sync.UseInMemoryCache();
});

builder.Services.AddHostedService<DemoWorkload>();

var app = builder.Build();
app.MapGet("/", () => Results.Text(
    "MB.ScopedDataSync.AwsLocal — SNS/SQS + RequestSnapshotOnMissing. Watch the logs."));
app.Run("http://0.0.0.0:5090");

static void EnsureAwsDemoCredentials()
{
    Environment.SetEnvironmentVariable(
        "AWS_ACCESS_KEY_ID",
        Environment.GetEnvironmentVariable("AWS_ACCESS_KEY_ID") ?? "test");
    Environment.SetEnvironmentVariable(
        "AWS_SECRET_ACCESS_KEY",
        Environment.GetEnvironmentVariable("AWS_SECRET_ACCESS_KEY") ?? "test");
    Environment.SetEnvironmentVariable(
        "AWS_DEFAULT_REGION",
        Environment.GetEnvironmentVariable("AWS_DEFAULT_REGION") ?? "us-east-1");
}
