using System.Collections.Concurrent;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using MB.ScopedDataSync.Abstractions.Serialization;

namespace MB.ScopedDataSync.Encryption;

public sealed class ScopedPayloadCryptography(
    ScopedDataSyncEncryptionRegistration registration,
    IEnumerable<IDataKeyProvider> providers) : IDisposable
{
    private const int KeySize = 32;
    private const int NonceSize = 12;
    private const int TagSize = 16;
    private const int SaltSize = 32;
    private readonly IReadOnlyDictionary<string, IDataKeyProvider> _providers = providers
        .ToDictionary(provider => provider.Name, StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, Lazy<Task<byte[]>>> _scopeKeys = new(StringComparer.Ordinal);

    public bool RequiresEncryptedPayloads
        => registration.Options.RequireEncryptedPayloads;

    public async Task<PreparedPayloadEncryption?> PrepareAsync(
        string scope,
        CancellationToken cancellationToken)
    {
        if (!registration.Options.TryGetScope(scope, out var options)
            || options.Mode == EncryptionMode.Disabled)
        {
            if (registration.Options.RequireEncryptedPayloads)
            {
                throw new InvalidOperationException(
                    $"Encrypted payloads are required, but encryption is disabled for scope '{scope}'.");
            }

            return null;
        }

        var provider = GetProvider(options.KeyProvider!, scope);
        if (options.Mode == EncryptionMode.PerEvent)
        {
            var generated = await provider.GenerateAndWrapAsync(
                options.KeyId!,
                scope,
                cancellationToken).ConfigureAwait(false);
            if (generated.PlaintextKey.Length != KeySize)
            {
                generated.Dispose();
                throw new CryptographicException("The data key provider must return a 256-bit key.");
            }

            return new PreparedPayloadEncryption(
                scope,
                EncryptionMode.PerEvent,
                provider.Name,
                options.KeyId!,
                generated);
        }

        var wrapped = Convert.FromBase64String(options.WrappedScopeKey!);
        var scopeKey = await GetScopeKeyAsync(
            provider,
            options.KeyId!,
            scope,
            "scope-dek",
            wrapped,
            cancellationToken).ConfigureAwait(false);

        if (scopeKey.Length != KeySize)
        {
            throw new CryptographicException("The scope key must be 256 bits.");
        }

        return new PreparedPayloadEncryption(
            scope,
            EncryptionMode.PerScope,
            provider.Name,
            options.KeyId!,
            new ProtectedDataKey(scopeKey.ToArray(), wrapped));
    }

    public async Task<byte[]> DecryptAsync(
        string scope,
        string topic,
        Guid eventId,
        string entityId,
        long version,
        DateTimeOffset occurredAtUtc,
        string ciphertextBase64,
        string protectionJson,
        CancellationToken cancellationToken)
    {
        var envelope = JsonSerializer.Deserialize<PayloadProtectionEnvelope>(
                protectionJson,
                ScopedDataSyncJson.Options)
            ?? throw new CryptographicException("The protection metadata is empty.");
        if (envelope.FormatVersion != 1
            || envelope.Algorithm != "A256GCM"
            || envelope.KeyDerivation != "HKDF-SHA-256"
            || envelope.Scheme is not ("PerEvent" or "PerScope"))
        {
            throw new CryptographicException("The payload protection format is not supported.");
        }

        if (!registration.Options.TryGetScope(scope, out var scopeOptions))
        {
            throw new PayloadKeyProviderException(
                envelope.KeyProvider,
                new InvalidOperationException($"Encryption is not configured for scope '{scope}'."));
        }

        if (string.IsNullOrWhiteSpace(scopeOptions.KeyProvider)
            || !string.Equals(scopeOptions.KeyProvider, envelope.KeyProvider, StringComparison.Ordinal))
        {
            throw new PayloadKeyProviderException(
                envelope.KeyProvider,
                new InvalidOperationException($"The configured encryption provider does not match scope '{scope}'."));
        }

        if (!scopeOptions.AllowedKeyIds.Contains(envelope.KeyId))
        {
            throw new CryptographicException(
                $"The protection key is not allowed for scope '{scope}'.");
        }

        var provider = GetProvider(envelope.KeyProvider, scope);
        var wrappedKey = Convert.FromBase64String(envelope.WrappedDataKey);
        var perEvent = envelope.Scheme == "PerEvent";
        var baseKey = perEvent
            ? await provider.UnwrapAsync(
                envelope.KeyId,
                scope,
                "event-dek",
                wrappedKey,
                cancellationToken).ConfigureAwait(false)
            : await GetScopeKeyAsync(
                provider,
                envelope.KeyId,
                scope,
                "scope-dek",
                wrappedKey,
                cancellationToken).ConfigureAwait(false);

        byte[]? salt = null;
        byte[]? nonce = null;
        byte[]? tag = null;
        byte[]? ciphertext = null;
        byte[]? fingerprint = null;
        byte[]? eventKey = null;
        byte[]? associatedData = null;
        byte[]? plaintext = null;
        byte[]? expectedFingerprint = null;
        try
        {
            if (baseKey.Length != KeySize)
            {
                throw new CryptographicException("The unwrapped data key must be 256 bits.");
            }

            salt = Convert.FromBase64String(envelope.Salt);
            nonce = Convert.FromBase64String(envelope.Nonce);
            tag = Convert.FromBase64String(envelope.Tag);
            ciphertext = Convert.FromBase64String(ciphertextBase64);
            fingerprint = Convert.FromBase64String(envelope.Fingerprint);
            eventKey = DeriveEventKey(baseKey, salt, scope, eventId);
            plaintext = new byte[ciphertext.Length];
            associatedData = CreateAssociatedData(
                scope,
                topic,
                eventId,
                entityId,
                version,
                occurredAtUtc,
                envelope.Scheme,
                envelope.KeyProvider,
                envelope.KeyId,
                envelope.WrappedDataKey,
                envelope.Salt,
                envelope.Fingerprint);
            using (var aes = new AesGcm(eventKey, TagSize))
            {
                aes.Decrypt(nonce, ciphertext, tag, plaintext, associatedData);
            }

            expectedFingerprint = CreateFingerprint(eventKey, plaintext);
            if (!CryptographicOperations.FixedTimeEquals(expectedFingerprint, fingerprint))
            {
                throw new CryptographicException("The decrypted payload fingerprint is invalid.");
            }

            var result = plaintext;
            plaintext = null;
            return result;
        }
        finally
        {
            Zero(salt);
            Zero(nonce);
            Zero(tag);
            Zero(ciphertext);
            Zero(fingerprint);
            Zero(eventKey);
            Zero(associatedData);
            Zero(plaintext);
            Zero(expectedFingerprint);
            if (perEvent)
            {
                CryptographicOperations.ZeroMemory(baseKey);
            }
        }
    }

    private IDataKeyProvider GetProvider(string name, string scope)
        => _providers.TryGetValue(name, out var provider)
            ? provider
            : throw new PayloadKeyProviderException(
                name,
                new InvalidOperationException(
                    $"Encryption provider '{name}' required by scope '{scope}' is not registered."));

    private async Task<byte[]> GetScopeKeyAsync(
        IDataKeyProvider provider,
        string keyId,
        string scope,
        string purpose,
        byte[] wrappedKey,
        CancellationToken cancellationToken)
    {
        var cacheKey = CreateCacheKey(provider.Name, keyId, scope, wrappedKey);
        var lazy = _scopeKeys.GetOrAdd(
            cacheKey,
            _ => new Lazy<Task<byte[]>>(
                () => provider.UnwrapAsync(keyId, scope, purpose, wrappedKey, CancellationToken.None),
                LazyThreadSafetyMode.ExecutionAndPublication));
        try
        {
            return await lazy.Value.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch when (lazy.IsValueCreated && lazy.Value.IsFaulted)
        {
            _scopeKeys.TryRemove(cacheKey, out _);
            throw;
        }
    }

    private static string CreateCacheKey(string provider, string keyId, string scope, byte[] wrappedKey)
    {
        var hash = SHA256.HashData(wrappedKey);
        return $"{provider}\n{keyId}\n{scope}\n{Convert.ToHexString(hash)}";
    }

    private static void Zero(byte[]? value)
    {
        if (value is not null)
        {
            CryptographicOperations.ZeroMemory(value);
        }
    }

    private static byte[] DeriveEventKey(byte[] baseKey, byte[] salt, string scope, Guid eventId)
    {
        var info = Encoding.UTF8.GetBytes($"MB.ScopedDataSync:event:v1:{scope}:{eventId:N}");
        var result = HKDF.DeriveKey(HashAlgorithmName.SHA256, baseKey, KeySize, salt, info);
        CryptographicOperations.ZeroMemory(info);
        return result;
    }

    private static byte[] CreateFingerprint(byte[] eventKey, ReadOnlySpan<byte> plaintext)
    {
        var auditInfo = Encoding.UTF8.GetBytes("MB.ScopedDataSync:audit:v1");
        var auditKey = HKDF.DeriveKey(
            HashAlgorithmName.SHA256,
            eventKey,
            KeySize,
            null,
            auditInfo);
        var result = HMACSHA256.HashData(auditKey, plaintext);
        CryptographicOperations.ZeroMemory(auditInfo);
        CryptographicOperations.ZeroMemory(auditKey);
        return result;
    }

    private static byte[] CreateAssociatedData(
        string scope,
        string topic,
        Guid eventId,
        string entityId,
        long version,
        DateTimeOffset occurredAtUtc,
        string scheme,
        string provider,
        string keyId,
        string wrappedDataKey,
        string salt,
        string fingerprint)
    {
        using var stream = new MemoryStream();
        using var writer = new Utf8JsonWriter(stream);
        writer.WriteStartArray();
        writer.WriteStringValue("MB.ScopedDataSync:payload:v1");
        writer.WriteStringValue(scope);
        writer.WriteStringValue(topic);
        writer.WriteStringValue(eventId.ToString("N"));
        writer.WriteStringValue(entityId);
        writer.WriteNumberValue(version);
        writer.WriteNumberValue(occurredAtUtc.ToUniversalTime().Ticks);
        writer.WriteStringValue(scheme);
        writer.WriteStringValue(provider);
        writer.WriteStringValue(keyId);
        writer.WriteStringValue(wrappedDataKey);
        writer.WriteStringValue(salt);
        writer.WriteStringValue(fingerprint);
        writer.WriteEndArray();
        writer.Flush();
        return stream.ToArray();
    }

    public void Dispose()
    {
        foreach (var lazy in _scopeKeys.Values)
        {
            if (lazy.IsValueCreated && lazy.Value.IsCompletedSuccessfully)
            {
                CryptographicOperations.ZeroMemory(lazy.Value.Result);
            }
        }

        _scopeKeys.Clear();
    }

    public sealed class PreparedPayloadEncryption : IDisposable
    {
        private readonly ProtectedDataKey _dataKey;
        private readonly string _scope;
        private readonly EncryptionMode _mode;
        private readonly string _provider;
        private readonly string _keyId;

        internal PreparedPayloadEncryption(
            string scope,
            EncryptionMode mode,
            string provider,
            string keyId,
            ProtectedDataKey dataKey)
        {
            _scope = scope;
            _mode = mode;
            _provider = provider;
            _keyId = keyId;
            _dataKey = dataKey;
        }

        public ProtectedPayload Encrypt(
            ReadOnlySpan<byte> plaintext,
            string topic,
            Guid eventId,
            string entityId,
            long version,
            DateTimeOffset occurredAtUtc)
        {
            var salt = RandomNumberGenerator.GetBytes(SaltSize);
            var nonce = RandomNumberGenerator.GetBytes(NonceSize);
            var eventKey = DeriveEventKey(_dataKey.PlaintextKey, salt, _scope, eventId);
            byte[]? fingerprint = null;
            byte[]? aad = null;
            byte[]? ciphertext = null;
            byte[]? tag = null;
            try
            {
                fingerprint = CreateFingerprint(eventKey, plaintext);
                var saltText = Convert.ToBase64String(salt);
                var fingerprintText = Convert.ToBase64String(fingerprint);
                var wrappedDataKey = Convert.ToBase64String(_dataKey.WrappedKey);
                aad = CreateAssociatedData(
                    _scope,
                    topic,
                    eventId,
                    entityId,
                    version,
                    occurredAtUtc,
                    _mode.ToString(),
                    _provider,
                    _keyId,
                    wrappedDataKey,
                    saltText,
                    fingerprintText);
                ciphertext = new byte[plaintext.Length];
                tag = new byte[TagSize];
                using (var aes = new AesGcm(eventKey, TagSize))
                {
                    aes.Encrypt(nonce, plaintext, ciphertext, tag, aad);
                }

                var protection = new PayloadProtectionEnvelope(
                    1,
                    _mode.ToString(),
                    _provider,
                    _keyId,
                    "HKDF-SHA-256",
                    "A256GCM",
                    wrappedDataKey,
                    saltText,
                    Convert.ToBase64String(nonce),
                    Convert.ToBase64String(tag),
                    fingerprintText);
                var ciphertextText = Convert.ToBase64String(ciphertext);
                return new ProtectedPayload(
                    JsonSerializer.Serialize(ciphertextText),
                    JsonSerializer.Serialize(protection, ScopedDataSyncJson.Options));
            }
            finally
            {
                CryptographicOperations.ZeroMemory(eventKey);
                Zero(fingerprint);
                Zero(aad);
                Zero(ciphertext);
                Zero(tag);
                CryptographicOperations.ZeroMemory(salt);
                CryptographicOperations.ZeroMemory(nonce);
            }
        }

        public void Dispose()
        {
            _dataKey.Dispose();
            GC.SuppressFinalize(this);
        }
    }
}

public sealed record ProtectedPayload(string PayloadJson, string ProtectionJson);

public sealed record PayloadProtectionEnvelope(
    int FormatVersion,
    string Scheme,
    string KeyProvider,
    string KeyId,
    string KeyDerivation,
    string Algorithm,
    string WrappedDataKey,
    string Salt,
    string Nonce,
    string Tag,
    string Fingerprint);
