using MB.ScopedDataSync.Abstractions.Validation;

namespace MB.ScopedDataSync.Encryption;

public sealed class ScopedDataSyncEncryptionOptions
{
    private readonly Dictionary<string, ScopedPayloadEncryptionOptions> _scopes =
        new(StringComparer.Ordinal);

    public bool RequireEncryptedPayloads { get; set; }

    public IReadOnlyDictionary<string, ScopedPayloadEncryptionOptions> Scopes => _scopes;

    public ScopedDataSyncEncryptionOptions ForScope(
        string scope,
        Action<ScopedPayloadEncryptionOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);
        SyncNameRules.ThrowIfInvalidScope(scope);
        if (_scopes.ContainsKey(scope))
        {
            throw new InvalidOperationException($"Encryption is already configured for scope '{scope}'.");
        }

        var options = new ScopedPayloadEncryptionOptions();
        configure(options);
        if (!Enum.IsDefined(options.Mode))
        {
            throw new ArgumentOutOfRangeException(nameof(configure), options.Mode, "Encryption mode is not supported.");
        }

        if (options.Mode != EncryptionMode.Disabled)
        {
            if (string.IsNullOrWhiteSpace(options.KeyProvider))
            {
                throw new InvalidOperationException($"Encryption provider is required for scope '{scope}'.");
            }

            if (string.IsNullOrWhiteSpace(options.KeyId))
            {
                throw new InvalidOperationException($"Key id is required for scope '{scope}'.");
            }

            if (options.Mode == EncryptionMode.PerScope
                && string.IsNullOrWhiteSpace(options.WrappedScopeKey))
            {
                throw new InvalidOperationException(
                    $"A wrapped scope key is required for per-scope encryption on '{scope}'.");
            }

            if (options.Mode == EncryptionMode.PerScope)
            {
                try
                {
                    if (Convert.FromBase64String(options.WrappedScopeKey!).Length == 0)
                    {
                        throw new FormatException("The wrapped scope key is empty.");
                    }
                }
                catch (FormatException exception)
                {
                    throw new InvalidOperationException(
                        $"The wrapped scope key for '{scope}' must be non-empty Base64.",
                        exception);
                }
            }

            options.AllowKeyId(options.KeyId!);
        }

        _scopes.Add(scope, options);
        return this;
    }

    internal bool TryGetScope(string scope, out ScopedPayloadEncryptionOptions options)
        => _scopes.TryGetValue(scope, out options!);
}

public sealed class ScopedPayloadEncryptionOptions
{
    private readonly HashSet<string> _allowedKeyIds = new(StringComparer.Ordinal);

    public EncryptionMode Mode { get; set; }

    public string? KeyProvider { get; set; }

    public string? KeyId { get; set; }

    public string? WrappedScopeKey { get; set; }

    public IReadOnlySet<string> AllowedKeyIds => _allowedKeyIds;

    public ScopedPayloadEncryptionOptions AllowKeyId(string keyId)
    {
        if (string.IsNullOrWhiteSpace(keyId))
        {
            throw new ArgumentException("A key id is required.", nameof(keyId));
        }

        _allowedKeyIds.Add(keyId);
        return this;
    }
}
