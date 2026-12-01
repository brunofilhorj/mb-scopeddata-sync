namespace MB.ScopedDataSync.Encryption;

public interface IDataKeyProvider
{
    string Name { get; }

    Task<ProtectedDataKey> GenerateAndWrapAsync(
        string keyId,
        string scope,
        CancellationToken cancellationToken);

    Task<byte[]> UnwrapAsync(
        string keyId,
        string scope,
        string purpose,
        ReadOnlyMemory<byte> wrappedKey,
        CancellationToken cancellationToken);

    Task<byte[]> GenerateAndWrapScopeKeyAsync(
        string keyId,
        string scope,
        CancellationToken cancellationToken);
}
