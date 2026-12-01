using Amazon;
using Amazon.KeyManagementService;
using Amazon.KeyManagementService.Model;
using MB.ScopedDataSync.Encryption;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace MB.ScopedDataSync.Encryption.AwsKms;

public sealed class AwsKmsDataKeyProvider(IAmazonKeyManagementService kms) : IDataKeyProvider
{
    public string Name => "AwsKms";

    public async Task<ProtectedDataKey> GenerateAndWrapAsync(
        string keyId,
        string scope,
        CancellationToken cancellationToken)
        => await GenerateAndWrapAsync(keyId, scope, "event-dek", cancellationToken).ConfigureAwait(false);

    private async Task<ProtectedDataKey> GenerateAndWrapAsync(
        string keyId,
        string scope,
        string purpose,
        CancellationToken cancellationToken)
    {
        try
        {
            var response = await kms.GenerateDataKeyAsync(
                new GenerateDataKeyRequest
                {
                    KeyId = keyId,
                    KeySpec = DataKeySpec.AES_256,
                    EncryptionContext = CreateContext(scope, purpose)
                },
                cancellationToken).ConfigureAwait(false);
            using (response.Plaintext)
            {
                return new ProtectedDataKey(response.Plaintext.ToArray(), response.CiphertextBlob.ToArray());
            }
        }
        catch (Exception exception) when (exception is not OperationCanceledException)
        {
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
            using var ciphertext = new MemoryStream(wrappedKey.ToArray(), writable: false);
            var response = await kms.DecryptAsync(
                new DecryptRequest
                {
                    KeyId = keyId,
                    CiphertextBlob = ciphertext,
                    EncryptionContext = CreateContext(scope, purpose)
                },
                cancellationToken).ConfigureAwait(false);
            using (response.Plaintext)
            {
                return response.Plaintext.ToArray();
            }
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
        using var generated = await GenerateAndWrapAsync(keyId, scope, "scope-dek", cancellationToken)
            .ConfigureAwait(false);
        return generated.WrappedKey.ToArray();
    }

    private static Dictionary<string, string> CreateContext(string scope, string purpose)
        => new(StringComparer.Ordinal)
        {
            ["scoped-data-sync:scope"] = scope,
            ["scoped-data-sync:purpose"] = purpose
        };
}

public sealed class AwsKmsEncryptionOptions
{
    public string Region { get; set; } = string.Empty;
}

public static class AwsKmsEncryptionServiceCollectionExtensions
{
    public static IServiceCollection AddScopedDataSyncAwsKms(
        this IServiceCollection services,
        Action<AwsKmsEncryptionOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);
        var options = new AwsKmsEncryptionOptions();
        configure(options);
        if (string.IsNullOrWhiteSpace(options.Region))
        {
            throw new InvalidOperationException("AWS KMS encryption requires a region.");
        }

        services.TryAddSingleton<IAmazonKeyManagementService>(_ =>
            new AmazonKeyManagementServiceClient(RegionEndpoint.GetBySystemName(options.Region)));
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IDataKeyProvider, AwsKmsDataKeyProvider>());
        return services;
    }
}
