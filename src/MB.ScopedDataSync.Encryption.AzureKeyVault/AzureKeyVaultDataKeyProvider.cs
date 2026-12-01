using System.Collections.Concurrent;
using System.Security.Cryptography;
using Azure.Core;
using Azure.Identity;
using Azure.Security.KeyVault.Keys.Cryptography;
using MB.ScopedDataSync.Encryption;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace MB.ScopedDataSync.Encryption.AzureKeyVault;

public sealed class AzureKeyVaultDataKeyProvider(TokenCredential credential) : IDataKeyProvider
{
    private readonly ConcurrentDictionary<string, CryptographyClient> _clients = new(StringComparer.Ordinal);

    public string Name => "AzureKeyVault";

    public async Task<ProtectedDataKey> GenerateAndWrapAsync(
        string keyId,
        string scope,
        CancellationToken cancellationToken)
    {
        var plaintextKey = RandomNumberGenerator.GetBytes(32);
        try
        {
            var result = await GetClient(keyId)
                .WrapKeyAsync(KeyWrapAlgorithm.RsaOaep256, plaintextKey, cancellationToken)
                .ConfigureAwait(false);
            return new ProtectedDataKey(plaintextKey, result.EncryptedKey);
        }
        catch (Exception exception) when (exception is not OperationCanceledException)
        {
            CryptographicOperations.ZeroMemory(plaintextKey);
            throw new PayloadKeyProviderException(Name, exception);
        }
    }

    public async Task<byte[]> UnwrapAsync(
        string keyId,
        string scope,
        string purpose,
        ReadOnlyMemory<byte> wrappedKey,
        CancellationToken cancellationToken)
    {
        try
        {
            var result = await GetClient(keyId)
                .UnwrapKeyAsync(
                    KeyWrapAlgorithm.RsaOaep256,
                    wrappedKey.ToArray(),
                    cancellationToken)
                .ConfigureAwait(false);
            return result.Key;
        }
        catch (Exception exception) when (exception is not OperationCanceledException)
        {
            throw new PayloadKeyProviderException(Name, exception);
        }
    }

    public async Task<byte[]> GenerateAndWrapScopeKeyAsync(
        string keyId,
        string scope,
        CancellationToken cancellationToken)
    {
        var plaintextKey = RandomNumberGenerator.GetBytes(32);
        try
        {
            var result = await GetClient(keyId)
                .WrapKeyAsync(KeyWrapAlgorithm.RsaOaep256, plaintextKey, cancellationToken)
                .ConfigureAwait(false);
            return result.EncryptedKey;
        }
        catch (Exception exception) when (exception is not OperationCanceledException)
        {
            throw new PayloadKeyProviderException(Name, exception);
        }
        finally
        {
            CryptographicOperations.ZeroMemory(plaintextKey);
        }
    }

    private CryptographyClient GetClient(string keyId)
        => _clients.GetOrAdd(keyId, uri => new CryptographyClient(new Uri(uri), credential));
}

public sealed class AzureKeyVaultEncryptionOptions
{
    public TokenCredential? Credential { get; set; }
}

public static class AzureKeyVaultEncryptionServiceCollectionExtensions
{
    public static IServiceCollection AddScopedDataSyncAzureKeyVault(
        this IServiceCollection services,
        Action<AzureKeyVaultEncryptionOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        var options = new AzureKeyVaultEncryptionOptions();
        configure?.Invoke(options);
        var credential = options.Credential ?? new DefaultAzureCredential();
        services.TryAddSingleton(credential);
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IDataKeyProvider, AzureKeyVaultDataKeyProvider>());
        return services;
    }
}
