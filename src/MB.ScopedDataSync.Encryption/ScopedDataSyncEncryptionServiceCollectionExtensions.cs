using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace MB.ScopedDataSync.Encryption;

public static class ScopedDataSyncEncryptionServiceCollectionExtensions
{
    public static IServiceCollection AddScopedDataSyncEncryption(
        this IServiceCollection services,
        Action<ScopedDataSyncEncryptionOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);
        if (services.Any(descriptor => descriptor.ServiceType == typeof(ScopedDataSyncEncryptionRegistration)))
        {
            throw new InvalidOperationException("Scoped Data Sync encryption is already configured.");
        }

        var options = new ScopedDataSyncEncryptionOptions();
        configure(options);
        services.AddSingleton(new ScopedDataSyncEncryptionRegistration(options));
        services.TryAddSingleton<ScopedPayloadCryptography>();
        return services;
    }
}

public sealed record ScopedDataSyncEncryptionRegistration(ScopedDataSyncEncryptionOptions Options);
