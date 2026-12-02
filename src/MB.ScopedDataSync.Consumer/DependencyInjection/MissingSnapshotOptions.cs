namespace MB.ScopedDataSync.Consumer.DependencyInjection;

/// <summary>Limites da espera de uma leitura enquanto o snapshot solicitado é aplicado.</summary>
public sealed class MissingSnapshotOptions
{
    /// <summary>Prazo total para publicar o pedido e observar o snapshot no store.</summary>
    public TimeSpan WaitTimeout { get; set; } = TimeSpan.FromSeconds(2);

    /// <summary>Intervalo máximo entre consultas ao store durante a espera.</summary>
    public TimeSpan PollInterval { get; set; } = TimeSpan.FromMilliseconds(100);
}
