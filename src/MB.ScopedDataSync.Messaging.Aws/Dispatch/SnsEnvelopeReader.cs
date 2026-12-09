using System.Security.Cryptography;
using System.Text.Json;
using MB.ScopedDataSync.Encryption;

namespace MB.ScopedDataSync.Messaging.Aws.Dispatch;

internal static class SnsEnvelopeReader
{
    public static async Task<ScopedEventEnvelope<TPayload>> ReadAsync<TPayload>(
        string value,
        string topicArn,
        ScopedPayloadCryptography? cryptography,
        CancellationToken cancellationToken)
    {
        using var document = JsonDocument.Parse(value);
        var root = document.RootElement;
        var entityId = root.GetProperty("entityId").GetString();
        var scope = root.GetProperty("scope").GetString();
        SyncNameRules.ThrowIfInvalidEntityId(entityId);
        SyncNameRules.ThrowIfInvalidScope(scope);
        var version = root.GetProperty("version").GetInt64();
        var occurredAtUtc = root.GetProperty("occurredAtUtc").GetDateTimeOffset();

        TPayload? payload;
        if (root.TryGetProperty("protection", out var protection))
        {
            if (cryptography is null)
            {
                throw new PayloadKeyProviderException(
                    "unregistered",
                    new InvalidOperationException("Encrypted events require an encryption provider."));
            }

            var eventId = root.GetProperty("eventId").GetGuid();
            var ciphertext = root.GetProperty("payload").GetString()
                ?? throw new CryptographicException("The encrypted payload is missing.");
            var plaintext = await cryptography.DecryptAsync(
                scope!,
                topicArn,
                eventId,
                entityId!,
                version,
                occurredAtUtc,
                ciphertext,
                protection.GetRawText(),
                cancellationToken).ConfigureAwait(false);
            try
            {
                payload = JsonSerializer.Deserialize<TPayload>(plaintext, ScopedDataSyncJson.Options);
            }
            finally
            {
                CryptographicOperations.ZeroMemory(plaintext);
            }
        }
        else
        {
            if (cryptography?.RequiresEncryptedPayloads == true)
            {
                throw new InvalidOperationException("This consumer requires encrypted payloads.");
            }

            payload = root.GetProperty("payload").Deserialize<TPayload>(ScopedDataSyncJson.Options);
        }

        if (payload is null)
        {
            throw new InvalidOperationException("The SNS payload must be present. An empty collection is [].");
        }

        return new ScopedEventEnvelope<TPayload>(
            entityId!,
            scope!,
            version,
            payload,
            occurredAtUtc);
    }

    public static string? TryReadEntityId(string value)
    {
        try
        {
            using var document = JsonDocument.Parse(value);
            if (!document.RootElement.TryGetProperty("entityId", out var property))
            {
                return null;
            }

            var entityId = property.GetString();
            SyncNameRules.ThrowIfInvalidEntityId(entityId);
            return entityId;
        }
        catch (Exception exception) when (exception is not OperationCanceledException)
        {
            return null;
        }
    }
}
