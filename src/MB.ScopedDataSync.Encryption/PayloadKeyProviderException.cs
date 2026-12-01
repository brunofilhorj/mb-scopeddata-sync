namespace MB.ScopedDataSync.Encryption;

public sealed class PayloadKeyProviderException(string providerName, Exception innerException)
    : Exception($"The {providerName} key provider could not complete the key operation.", innerException)
{
    public string ProviderName { get; } = providerName;
}
