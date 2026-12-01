using MB.ScopedDataSync.Abstractions.Validation;

namespace MB.ScopedDataSync.Encryption;

public static class ScopedDataKeyProvisioning
{
    public static async Task<string> CreateWrappedScopeKeyAsync(
        this IDataKeyProvider provider,
        string keyId,
        string scope,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(provider);
        SyncNameRules.ThrowIfInvalidScope(scope);
        var wrapped = await provider.GenerateAndWrapScopeKeyAsync(keyId, scope, cancellationToken)
            .ConfigureAwait(false);
        if (wrapped.Length == 0)
        {
            throw new InvalidOperationException("The key provider returned an empty wrapped scope key.");
        }

        return Convert.ToBase64String(wrapped);
    }
}
