# MB.ScopedDataSync.Messaging.Aws

SNS e SQS opcionais dos dois lados. O produtor publica no tópico SNS. O consumidor lê uma fila SQS assinante desse tópico e chama `ApplyEventAsync`. O domínio continua lendo por `IScopeReader<T>`.

Sem este pacote, o serviço aplica o envelope do próprio jeito. `AddScopedDataSync<T>` não abre cliente AWS. A outbox continua em `MB.ScopedDataSync.Producer`. Este pacote implementa `IOutboxKafkaPublisher` com o cliente SNS.

Instalar este pacote traz `Consumer`, `Producer` e, de forma transitiva, `Abstractions`.

O padrão é sempre SNS na publicação e SQS na leitura, também quando só existe um serviço consumidor. A fila assina o tópico. O produtor não escolhe a fila e não muda quando entra outro consumidor: o serviço novo cria a própria fila e assina o mesmo tópico.

## Quando usar

O fato chega pelo tópico SNS, a fila do serviço já está assinada, e o processo quer manter cache ou banco atualizados sem escrever o `BackgroundService`. No serviço que é a fonte, o mesmo pacote envia a linha da outbox para o ARN do tópico.

SQS guarda a mensagem por no máximo 14 dias e a apaga depois do consume. Não há log compactado. Um serviço novo, ou um que ficou parado além da retenção, não reconstrói o estado pela fila. Para esse caso habilite `RequestSnapshotOnMissing`. A cerca de versão continua descartando evento antigo e repetido.

## Quando não usar

Não use `AddScopedDataSyncSnsProducer` se o transporte não for SNS. Não registre este produtor junto de `AddScopedDataSyncKafkaProducer`: os dois implementam `IOutboxKafkaPublisher` e a segunda composição falha. Não use o consumidor se a projeção entra por outro canal: nesse caso chame `GetRequiredEventConsumerUpdater<T>()` no job do serviço.

## Instalação

```bash
dotnet add package MB.ScopedDataSync.Messaging.Aws
dotnet add package MB.ScopedDataSync.Caching.Redis
```

## Tópico e fila

Um tópico SNS por escopo. Uma fila SQS por serviço e por escopo, com assinatura no tópico. Raw message delivery fica desligado: o corpo que chega na fila é a notificação SNS, e o envelope publicado está em `Message`. O `TopicArn` dessa notificação é o mesmo ARN gravado na outbox e entra na decifragem.

A política da fila precisa deixar o tópico chamar `SendMessage`. A confirmação da assinatura SQS é da infraestrutura. Mensagem de controle que ainda assim aparecer na fila é apagada.

O nome que a outbox chama de tópico é o ARN, no formato `arn:aws:sns:region:account:name`. Payload acima de 256 KB é recusado antes do envio. Coleção vazia continua `[]`.

Tópico e fila FIFO, com nome terminando em `.fifo`, são opcionais. O produtor então envia `MessageGroupId` igual ao `entityId` e `MessageDeduplicationId` igual ao `eventId`. No standard esses campos não saem. A cerca de versão segue valendo nos dois modos.

Credenciais vêm da cadeia padrão do SDK: role da tarefa, variável de ambiente ou perfil. A região é reaplicada depois de `Configure`, `ConfigureSqs` e `ConfigureSns`.

## Bootstrap

A ordem entre `AddScopedDataSyncSqs` e `AddScopedDataSync<T>` não importa. O host lê as filas na subida. `FromSqsQueue` sem o cliente, ou o cliente sem nenhuma fila, falha nessa subida, antes de chamar a AWS.

```csharp
services.AddScopedDataSyncSqs(aws =>
{
    aws.Region = configuration["Aws:Region"]!;
});

services.AddScopedDataSync<PositionSnapshot>(sync =>
{
    sync.WithScope("positions");
    sync.FromSqsQueue(configuration["Aws:Queues:positions"]!);
    sync.UseRedisCache(cache =>
    {
        cache.ConnectionString = configuration["Redis:ConnectionString"];
        cache.ServiceName = configuration["Redis:ServiceName"]!;
        cache.Database = configuration.GetValue("Redis:Database", -1);
    });
});

services.AddScopedDataSync<EntityProfile>(sync =>
{
    sync.WithScope("profile");
    sync.FromSqsQueue(configuration["Aws:Queues:profile"]!);
    sync.UseRedisCache(cache =>
    {
        cache.ConnectionString = configuration["Redis:ConnectionString"];
        cache.ServiceName = configuration["Redis:ServiceName"]!;
        cache.Database = configuration.GetValue("Redis:Database", -1);
    });
});
```

```json
{
  "Aws": {
    "Region": "us-east-1",
    "Topics": {
      "positions": "arn:aws:sns:us-east-1:123456789012:entity-positions",
      "profile": "arn:aws:sns:us-east-1:123456789012:entity-profile"
    },
    "Queues": {
      "positions": "https://sqs.us-east-1.amazonaws.com/123456789012/positions-api-entity-positions",
      "profile": "https://sqs.us-east-1.amazonaws.com/123456789012/positions-api-entity-profile"
    }
  }
}
```

Cada `FromSqsQueue` é a fila deste serviço. O valor traz `entityId`, `scope`, `version`, `occurredAtUtc` e `payload`. Várias instâncias do mesmo serviço compartilham a mesma fila.

Quando a criptografia opcional está ativa, o adapter decifra o payload antes de chamar `ApplyEventAsync`. O tópico usado na cifra é o ARN. `RequireEncryptedPayloads` controla a aceitação temporária de mensagens antigas em claro. Se o KMS ou o Key Vault estiver indisponível, a mensagem não é apagada e volta em seguida. Veja o [guia de criptografia](../MB.ScopedDataSync.Encryption/README.md).

## Snapshot inicial opcional

Sem configuração extra, um miss no cache e no PostgreSQL continua retornando `Missing`. Para pedir o estado atual, o consumidor publica num tópico SNS de pedidos. O produtor lê a fila assinante desse tópico.

```csharp
services.AddScopedDataSyncSqs(aws =>
{
    aws.Region = configuration["Aws:Region"]!;
});

services.AddScopedDataSync<PositionSnapshot>(sync =>
{
    sync.WithScope("positions");
    sync.FromSqsQueue(configuration["Aws:Queues:positions"]!);
    sync.RequestSnapshotOnMissing(
        configuration["Aws:Topics:positionsSnapshotRequests"]!,
        options =>
        {
            options.WaitTimeout = TimeSpan.FromSeconds(2);
            options.PollInterval = TimeSpan.FromMilliseconds(100);
        });
    sync.UsePostgresStore(...);
});
```

O produtor registra a fila de pedidos junto da fonte que sabe montar o snapshot:

```csharp
services.AddScopedDataSyncSnsSnapshotSource<
    IReadOnlyList<PositionSnapshot>,
    PositionSnapshotSource>(
        scope: "positions",
        eventTopicArn: configuration["Aws:Topics:positions"]!,
        requestQueueUrl: configuration["Aws:Queues:positionsSnapshotRequests"]!);

services.AddScopedDataSyncSqs(aws =>
{
    aws.Region = configuration["Aws:Region"]!;
});
```

O host produtor também registra `AddScopedDataSyncProducer`, `AddScopedDataSyncSnsProducer` e `AddScopedDataSyncOutboxRelay`. Implemente `IScopedDataSyncSnapshotSource<TPayload>.LoadAsync` para buscar o estado atual. Retorne `null` se a entidade não existir, ou `ScopedDataSyncSnapshot<TPayload>` com payload e horário de origem. O handler publica esse payload no tópico do escopo por `IScopedEventPublisher`, que atribui a versão e grava a outbox. Exemplo da fonte no README do [Producer](../MB.ScopedDataSync.Producer/README.md).

O consumidor espera até `WaitTimeout` (2 segundos por padrão) e relê cache ou banco. Se a fonte não encontrar a entidade ou o evento não chegar no prazo, o resultado continua `Missing`. Falha ao publicar o pedido sai em `ReadAsync`. Falha ao consultar a fonte ou publicar o evento deixa a mensagem na fila. A fonte deve ser só de leitura: uma reentrega pode publicar o snapshot de novo, com outra versão.

`samples/MB.ScopedDataSync.AwsLocal` exercita esse fluxo ponta a ponta com LocalStack e Postgres: outbox → SNS → SQS → cache, mais `RequestSnapshotOnMissing` contra uma fonte em memória.

```bash
docker compose -f samples/MB.ScopedDataSync.AwsLocal/docker-compose.yml up -d
dotnet run --project samples/MB.ScopedDataSync.AwsLocal
```

Os logs alternam o caminho de snapshot (`inv-seeded`), a publicação ao vivo (`inv-live`) e a entidade ausente (`inv-unknown`), que permanece `Missing`. Pare o compose com `docker compose -f samples/MB.ScopedDataSync.AwsLocal/docker-compose.yml down`.

## Produtor

O serviço de negócio chama `IScopedEventPublisher.PublishAsync` com o ARN do tópico no lugar do nome Kafka. Este pacote só entra no envio.

`Region` vazio falha na composição. Uma segunda chamada também. Um `IOutboxKafkaPublisher` já registrado impede este método. Um publisher acrescentado depois falha na subida.

```csharp
services.AddScopedDataSyncProducer(options =>
{
    options.ConnectionString = configuration.GetConnectionString("EntityOutbox");
});
services.AddScopedDataSyncSnsProducer(aws =>
{
    aws.Region = configuration["Aws:Region"]!;
    aws.Configure = config =>
    {
        config.ServiceURL = configuration["Aws:ServiceUrl"];
    };
});
services.AddScopedDataSyncOutboxRelay(relay =>
{
    relay.BatchSize = 100;
    relay.IdleDelay = TimeSpan.FromSeconds(1);
});
```

```csharp
await publisher.PublishAsync(
    new PublishEntityEventRequest<IReadOnlyList<PositionSnapshot>>(
        investorId,
        "positions",
        configuration["Aws:Topics:positions"]!,
        positions,
        occurredAtUtc),
    cancellationToken);
```

O valor publicado é o JSON da outbox, e `[]` permanece `[]`. O ritmo do lote e a falha `OutboxRelayFaulted` estão no README de `MB.ScopedDataSync.Producer`.

## Delete

A mensagem só sai da fila depois do processamento.

- Apply aceito, ou descarte por versão antiga, apaga a mensagem.
- Falha ao gravar cache ou banco não apaga. O visibility dessa mensagem volta para 1 segundo, o handler recebe `SqsMessageRetrying` e as outras filas seguem.
- Falha de receive, delete ou visibility não derruba o processo. O handler recebe `SqsConsumerFaulted` e o loop continua.
- Payload inválido, escopo diferente do registrado ou versão que não é positiva chama `RecordSyncFailureAsync` quando o `entityId` é legível, e apaga a mensagem. Se a falha nem chega a ser gravada, a mensagem fica na fila.

`VisibilityTimeoutSeconds` vale durante o apply. O padrão é 30 segundos. Uma fila com redrive policy evita repetir uma mensagem quebrada para sempre. `WaitTimeSeconds` padrão é 20. `MaxNumberOfMessages` padrão é 10.

## Falha contida

O mesmo `IScopedDataSyncErrorHandler` do `Consumer` cobre o loop. Registre antes de `AddScopedDataSync`. Sem registro, a lib loga e segue. O handler não apaga a mensagem e não impede o retry. Se ele lançar, a exceção é logada e o loop continua.

Quando o apply entra pelo hosted service, o serviço não tem `try` em volta da mensagem. A falha de gravar vira `SqsMessageRetrying`. `SqsConsumerFaulted` é o receive, o delete, o visibility ou o dispatch.

```csharp
services.AddSingleton<IScopedDataSyncErrorHandler, OpsSyncErrorHandler>();

services.AddScopedDataSyncSqs(aws =>
{
    aws.Region = configuration["Aws:Region"]!;
});

services.AddScopedDataSync<PositionSnapshot>(sync =>
{
    sync.WithScope("positions");
    sync.FromSqsQueue(configuration["Aws:Queues:positions"]!);
    sync.UseRedisCache(BindRedis);
});

public sealed class OpsSyncErrorHandler(ILogger<OpsSyncErrorHandler> logger) : IScopedDataSyncErrorHandler
{
    public Task HandleAsync(ScopedDataSyncFailure failure, CancellationToken cancellationToken = default)
    {
        switch (failure.Kind)
        {
            case ScopedDataSyncFailureKind.CacheDegraded:
                logger.LogWarning(
                    failure.Exception,
                    "Leitura de {Scope} da entidade {EntityId} caiu para o banco.",
                    failure.Scope,
                    failure.EntityId);
                break;

            case ScopedDataSyncFailureKind.StaleAlertFailed:
                logger.LogWarning(
                    failure.Exception,
                    "Alerta de {Scope} da entidade {EntityId} não foi publicado.",
                    failure.Scope,
                    failure.EntityId);
                break;

            case ScopedDataSyncFailureKind.SqsMessageRetrying:
                logger.LogError(
                    failure.Exception,
                    "Evento de {Scope} da entidade {EntityId} permanece na fila.",
                    failure.Scope,
                    failure.EntityId);
                break;

            case ScopedDataSyncFailureKind.SqsConsumerFaulted:
                logger.LogError(
                    failure.Exception,
                    "Consumidor SQS falhou em {Operation} e o loop continua.",
                    failure.Operation);
                break;

            case ScopedDataSyncFailureKind.OutboxRelayFaulted:
                logger.LogError(
                    failure.Exception,
                    "Relay da outbox falhou e o lote continua sem published_at_utc.");
                break;
        }

        return Task.CompletedTask;
    }
}
```

`failure.Operation` é `sqs.apply`, `sqs.decrypt`, `sqs.record_failure`, `sqs.snapshot_request`, `sqs.receive`, `sqs.delete`, `sqs.visibility`, `sqs.dispatch` ou `outbox.dispatch`. `CacheDegraded` e `StaleAlertFailed` também chegam neste handler quando o escopo tem cache, banco ou sink de staleness. `OutboxRelayFaulted` chega no serviço que publica.

## Leitura

O domínio não vê fila nem cliente. `ReadAsync` devolve o snapshot gravado pelo apply. Sem evento ainda, `Data` vem nulo e `Freshness.Status` é `Missing`.

## Custo na AWS

Preço de lista em US East (N. Virginia), lido da página do MSK e da price list da AWS de novembro de 2026. São Paulo cobra mais nos dois lados. A proporção se mantém. Não entra NAT, PrivateLink, KMS nem tráfego entre regiões.

O MSK cobra o cluster o tempo todo. Três brokers `kafka.m7g.large` saem a cerca de US$ 447 por mês só de instância (`3 × 730 h × US$ 0,204`), mais US$ 0,10 por GB-mês de storage. O MSK Serverless cobra US$ 0,75 por cluster-hora, cerca de US$ 548 por mês parado, mais US$ 0,0015 por partição-hora, US$ 0,10 por GB escrito e US$ 0,05 por GB lido.

SNS e SQS cobram por request, sem piso. A conta abaixo usa payload de até 64 KB, dois serviços consumidores e receive/delete em lote de 10. Cada consumidor a mais multiplica a parte do SQS. Publish FIFO no SNS está em US$ 0,30 por milhão. Request FIFO no SQS está em US$ 0,50 por milhão. Publish standard no SNS está em US$ 0,50 por milhão, e a entrega SNS para SQS nesse modo não é cobrada. Request standard no SQS está em US$ 0,40 por milhão.

| Eventos / mês | MSK provisionado (piso) | MSK Serverless (piso) | SNS + SQS FIFO | SNS + SQS standard |
| --- | ---: | ---: | ---: | ---: |
| 1 milhão | ~US$ 450 | ~US$ 560 | ~US$ 1 | ~US$ 1 |
| 10 milhões | ~US$ 450 | ~US$ 560 | ~US$ 6 | ~US$ 7 |
| 100 milhões | ~US$ 450 | ~US$ 580 | ~US$ 56 | ~US$ 66 |
| 1 bilhão | sobe o tamanho do broker | ~US$ 750 em dados, além do piso | ~US$ 560 | ~US$ 660 |

No volume de projeção por entidade, SNS + SQS fica abaixo do piso do cluster. O piso de três brokers só encontra o FIFO perto de 800 milhões de eventos por mês, e nesse ponto o broker pequeno já não serve. Se o MSK já existe e é compartilhado, o custo marginal de mais um tópico é storage e um pouco de CPU.
