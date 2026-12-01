namespace MB.ScopedDataSync.Encryption;

public sealed class ProtectedDataKey(byte[] plaintextKey, byte[] wrappedKey) : IDisposable
{
    public byte[] PlaintextKey { get; } = plaintextKey ?? throw new ArgumentNullException(nameof(plaintextKey));

    public byte[] WrappedKey { get; } = wrappedKey ?? throw new ArgumentNullException(nameof(wrappedKey));

    public void Dispose()
        => System.Security.Cryptography.CryptographicOperations.ZeroMemory(PlaintextKey);
}
