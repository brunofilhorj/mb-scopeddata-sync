using MB.ScopedDataSync.Caching.InMemory.DependencyInjection;
using MB.ScopedDataSync.Consumer.DependencyInjection;
using MB.ScopedDataSync.Encryption;
using MB.ScopedDataSync.Observability.DependencyInjection;
using MB.ScopedDataSync.Observability.Metrics;
using MB.ScopedDataSync.ObservabilityLocal;
using MB.ScopedDataSync.Producer.Outbox;
using MB.ScopedDataSync.Producer.Publishing;
using OpenTelemetry.Metrics;

using var keyProvider = new LocalDemoDataKeyProvider();
const string encryptedScope = "positions-encrypted";
const string keyId = "local-demo-v1";
var wrappedScopeKey = await keyProvider.CreateWrappedScopeKeyAsync(keyId, encryptedScope);

var builder = WebApplication.CreateBuilder(args);
builder.Logging.SetMinimumLevel(LogLevel.Information);

builder.Services.AddScopedDataSyncObservability();
builder.Services.AddSingleton<IDataKeyProvider>(keyProvider);
builder.Services.AddScopedDataSyncEncryption(encryption =>
{
    encryption.ForScope(encryptedScope, scope =>
    {
        scope.Mode = EncryptionMode.PerScope;
        scope.KeyProvider = keyProvider.Name;
        scope.KeyId = keyId;
        scope.WrappedScopeKey = wrappedScopeKey;
    });
});
builder.Services.AddSingleton(TimeProvider.System);
builder.Services.AddSingleton<IEventOutbox, DemoEventOutbox>();
builder.Services.AddSingleton<IScopedEventPublisher>(services =>
    new ScopedEventPublisher(
        services.GetRequiredService<IEventOutbox>(),
        services.GetRequiredService<TimeProvider>(),
        services.GetRequiredService<ScopedPayloadCryptography>()));
builder.Services.AddScopedDataSync<PositionSnapshot>(sync =>
{
    sync.WithScope("positions");
    sync.WithStaleness(options =>
    {
        options.StaleAfter = TimeSpan.FromMinutes(2);
        options.AlertCooldown = TimeSpan.FromSeconds(20);
    });
    sync.UseInMemoryCache();
});
builder.Services.AddScopedDataSync<EncryptedPositionSnapshot>(sync =>
{
    sync.WithScope(encryptedScope);
    sync.WithStaleness(options =>
    {
        options.StaleAfter = TimeSpan.FromMinutes(2);
        options.AlertCooldown = TimeSpan.FromSeconds(20);
    });
    sync.UseInMemoryCache();
});
builder.Services.AddHostedService<DemoWorkload>();
builder.Services.AddHostedService<EncryptedDemoWorkload>();
builder.Services.AddOpenTelemetry()
    .WithMetrics(metrics => metrics
        .AddMeter(ScopedDataSyncTelemetry.Name)
        .AddPrometheusExporter());

var app = builder.Build();
app.MapPrometheusScrapingEndpoint();
app.MapGet("/", () => Results.Text("metrics at /metrics; see logs for plaintext and encrypted scope workloads"));
app.Run("http://0.0.0.0:5088");
