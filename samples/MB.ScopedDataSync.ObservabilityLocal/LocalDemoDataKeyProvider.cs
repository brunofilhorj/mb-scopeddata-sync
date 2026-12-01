using System.Security.Cryptography;
using System.Text.Json;
using MB.ScopedDataSync.Encryption;

namespace MB.ScopedDataSync.ObservabilityLocal;

internal sealed class LocalDemoDataKeyProvider : IDataKeyProvider, IDisposable
{
    private const int KeySize = 32;
    private const int NonceSize = 12;
    private const int TagSize = 16;
    private readonly byte[] _wrappingKey = RandomNumberGenerator.GetBytes(KeySize);

    public string Name => "LocalDemo";

    public Task<ProtectedDataKey> GenerateAndWrapAsync(
        string keyId,
        string scope,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var plaintextKey = RandomNumberGenerator.GetBytes(KeySize);
        try
        {
            var wrappedKey = Wrap(plaintextKey, keyId, scope, "event-dek");
            return Task.FromResult(new ProtectedDataKey(plaintextKey, wrappedKey));
        }
        catch
        {
            CryptographicOperations.ZeroMemory(plaintextKey);
            throw;
        }
    }

    public Task<byte[]> UnwrapAsync(
        string keyId,
        string scope,
        string purpose,
        ReadOnlyMemory<byte> wrappedKey,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (wrappedKey.Length < NonceSize + TagSize)
        {
            throw new CryptographicException("The wrapped demo key is invalid.");
        }

        var bytes = wrappedKey.Span;
        var nonce = bytes[..NonceSize];
        var ciphertext = bytes[NonceSize..^TagSize];
        var tag = bytes[^TagSize..];
        var plaintextKey = new byte[ciphertext.Length];
        var associatedData = CreateAssociatedData(keyId, scope, purpose);
        try
        {
            using var aes = new AesGcm(_wrappingKey, TagSize);
            aes.Decrypt(nonce, ciphertext, tag, plaintextKey, associatedData);
            return Task.FromResult(plaintextKey);
        }
        catch
        {
            CryptographicOperations.ZeroMemory(plaintextKey);
            throw;
        }
        finally
        {
            CryptographicOperations.ZeroMemory(associatedData);
        }
    }

    public Task<byte[]> GenerateAndWrapScopeKeyAsync(
        string keyId,
        string scope,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var plaintextKey = RandomNumberGenerator.GetBytes(KeySize);
        try
        {
            return Task.FromResult(Wrap(plaintextKey, keyId, scope, "scope-dek"));
        }
        finally
        {
            CryptographicOperations.ZeroMemory(plaintextKey);
        }
    }

    public void Dispose()
        => CryptographicOperations.ZeroMemory(_wrappingKey);

    private byte[] Wrap(byte[] plaintextKey, string keyId, string scope, string purpose)
    {
        var nonce = RandomNumberGenerator.GetBytes(NonceSize);
        var ciphertext = new byte[plaintextKey.Length];
        var tag = new byte[TagSize];
        var associatedData = CreateAssociatedData(keyId, scope, purpose);
        try
        {
            using var aes = new AesGcm(_wrappingKey, TagSize);
            aes.Encrypt(nonce, plaintextKey, ciphertext, tag, associatedData);
            var wrappedKey = new byte[NonceSize + ciphertext.Length + TagSize];
            nonce.CopyTo(wrappedKey, 0);
            ciphertext.CopyTo(wrappedKey, NonceSize);
            tag.CopyTo(wrappedKey, NonceSize + ciphertext.Length);
            return wrappedKey;
        }
        finally
        {
            CryptographicOperations.ZeroMemory(nonce);
            CryptographicOperations.ZeroMemory(ciphertext);
            CryptographicOperations.ZeroMemory(tag);
            CryptographicOperations.ZeroMemory(associatedData);
        }
    }

    private static byte[] CreateAssociatedData(string keyId, string scope, string purpose)
        => JsonSerializer.SerializeToUtf8Bytes(
            new[] { "MB.ScopedDataSync:local-demo:v1", keyId, scope, purpose });
}
