using Confluent.Kafka;

namespace MB.ScopedDataSync.Messaging.Kafka.DependencyInjection;

public sealed class ScopedDataSyncKafkaOptions
{
    public string? BootstrapServers { get; set; }

    public string? ClientId { get; set; }

    /// <summary>
    /// Grupo do serviço. Vale para todos os tópicos registrados com <c>FromKafkaTopic</c>.
    /// </summary>
    public string? GroupId { get; set; }

    /// <summary>
    /// Configuração de segurança do consumidor Kafka. Bootstrap, grupo e confirmação manual
    /// permanecem controlados pela biblioteca.
    /// </summary>
    public Action<ConsumerConfig>? ConfigureConsumer { get; set; }

    /// <summary>
    /// Configuração de segurança do produtor de pedidos de snapshot, quando habilitado.
    /// <c>Acks</c> volta para <see cref="Acks.All"/> depois deste callback.
    /// </summary>
    public Action<ProducerConfig>? ConfigureSnapshotRequests { get; set; }
}
