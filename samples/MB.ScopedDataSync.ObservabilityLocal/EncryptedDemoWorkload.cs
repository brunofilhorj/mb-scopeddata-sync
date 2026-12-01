using System.Security.Cryptography;
using System.Text.Json;
using MB.ScopedDataSync.Abstractions.Projection;
using MB.ScopedDataSync.Abstractions.Reading;
using MB.ScopedDataSync.Abstractions.Serialization;
using MB.ScopedDataSync.Consumer.DependencyInjection;
using MB.ScopedDataSync.Encryption;
using MB.ScopedDataSync.Producer.Publishing;

namespace MB.ScopedDataSync.ObservabilityLocal;

internal sealed class EncryptedDemoWorkload(
    IServiceProvider services,
    ILogger<EncryptedDemoWorkload> logger) : BackgroundService
{
    private const string Scope = "positions-encrypted";
    private const string Topic = "entity.positions-encrypted";
    private const string EntityId = "inv-encrypted";
    private static readonly EncryptedPositionSnapshot Payload = new("PETR4", 10);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var publisher = services.GetRequiredService<IScopedEventPublisher>();
        var cryptography = services.GetRequiredService<ScopedPayloadCryptography>();
        var updater = services.GetRequiredEventConsumerUpdater<EncryptedPositionSnapshot>();
        var reader = services.GetRequiredService<IScopeReader<EncryptedPositionSnapshot>>();

        while (!stoppingToken.IsCancellationRequested)
        {
            var published = await publisher.PublishAsync(
                new PublishEntityEventRequest<EncryptedPositionSnapshot>(
                    EntityId,
                    Scope,
                    Topic,
                    Payload),
                stoppingToken);
            var ciphertext = ReadCiphertext(published.PayloadJson);
            var protection = published.ProtectionJson
                ?? throw new InvalidOperationException("The encrypted scope did not produce protection metadata.");
            var plaintext = await cryptography.DecryptAsync(
                published.Scope,
                published.Topic,
                published.EventId,
                published.EntityId,
                published.Version,
                published.OccurredAtUtc,
                ciphertext,
                protection,
                stoppingToken);

            try
            {
                var payload = JsonSerializer.Deserialize<EncryptedPositionSnapshot>(
                    plaintext,
                    ScopedDataSyncJson.Options)
                    ?? throw new JsonException("The decrypted payload is empty.");
                await updater.ApplyEventAsync(
                    new ScopedEventEnvelope<EncryptedPositionSnapshot>(
                        published.EntityId,
                        published.Scope,
                        published.Version,
                        payload,
                        published.OccurredAtUtc),
                    stoppingToken);
            }
            finally
            {
                CryptographicOperations.ZeroMemory(plaintext);
            }

            var result = await reader.ReadAsync(EntityId, stoppingToken);
            logger.LogInformation(
                "encrypted positions version={Version} freshness={Freshness}",
                published.Version,
                result.Freshness.Status);
            await Task.Delay(TimeSpan.FromSeconds(2), stoppingToken);
        }
    }

    private static string ReadCiphertext(string payloadJson)
    {
        using var document = JsonDocument.Parse(payloadJson);
        return document.RootElement.GetString()
            ?? throw new JsonException("The encrypted payload is missing.");
    }
}
