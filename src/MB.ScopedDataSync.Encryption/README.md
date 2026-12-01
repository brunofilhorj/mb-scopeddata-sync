# MB.ScopedDataSync.Encryption

Criptografia client-side opcional para payloads de eventos. Quando habilitada, o producer cifra o JSON antes do `AppendAsync`: a outbox guarda ciphertext e metadados, nunca o payload original. O consumer decifra na entrada Kafka antes de chamar `ApplyEventAsync`.

## Instalação

```bash
dotnet add package MB.ScopedDataSync.Encryption
dotnet add package MB.ScopedDataSync.Encryption.AwsKms
# ou
dotnet add package MB.ScopedDataSync.Encryption.AzureKeyVault
```

`MB.ScopedDataSync.Encryption` contém AES-256-GCM, HKDF-SHA-256, formato do envelope e o contrato `IDataKeyProvider`. Os adapters cloud são opcionais e independentes entre si.

## Configuração AWS

```csharp
services.AddScopedDataSyncAwsKms(kms => kms.Region = configuration["AWS:Region"]!);

services.AddScopedDataSyncEncryption(encryption =>
{
    encryption.RequireEncryptedPayloads = true;
    encryption.ForScope("positions", scope =>
    {
        scope.Mode = EncryptionMode.PerScope;
        scope.KeyProvider = "AwsKms";
        scope.KeyId = configuration["ScopedDataSync:Encryption:Positions:KeyId"]!;
        scope.WrappedScopeKey = configuration["ScopedDataSync:Encryption:Positions:WrappedScopeKey"]!;
    });
});
```

O AWS SDK usa a cadeia padrão de credenciais (por exemplo, IAM Role). Não configure access keys no appsettings.
`PerEvent` exige `kms:GenerateDataKey` no producer e `kms:Decrypt` nos consumers. `PerScope` exige `kms:GenerateDataKey` no provisionamento e `kms:Decrypt` uma vez por processo e época no producer/consumer que usam o escopo.

## Configuração Azure

```csharp
services.AddScopedDataSyncAzureKeyVault();

services.AddScopedDataSyncEncryption(encryption =>
{
    encryption.RequireEncryptedPayloads = true;
    encryption.ForScope("positions", scope =>
    {
        scope.Mode = EncryptionMode.PerScope;
        scope.KeyProvider = "AzureKeyVault";
        scope.KeyId = configuration["ScopedDataSync:Encryption:Positions:KeyUri"]!;
        scope.WrappedScopeKey = configuration["ScopedDataSync:Encryption:Positions:WrappedScopeKey"]!;
    });
});
```

O adapter usa `DefaultAzureCredential` por padrão. Pode ser fornecido um `TokenCredential` explícito; em produção prefira Managed Identity ou Workload Identity. Para RSA, o adapter usa `RSA-OAEP-256`.
Conceda `wrapKey` às identidades que produzem e `unwrapKey` às que consomem. No modo `PerScope`, cada processo faz unwrap uma vez por época. Use um Key URI versionado para suportar replay e rotação previsível.

## Modos

- `Disabled`: mantém o formato atual em claro. É o padrão quando não há registro de criptografia.
- `PerEvent`: o producer gera/protege uma data key a cada publicação. O consumer chama `Unwrap`/`Decrypt` para cada evento.
- `PerScope`: usa uma data key AES-256 estável por escopo/época, protegida uma vez e compartilhada por meio de `WrappedScopeKey`. Cada processo faz unwrap na primeira utilização e mantém a chave em memória. A chave embrulhada é incluída em cada evento para permitir replay mesmo depois de rotação de configuração.

`CreateWrappedScopeKeyAsync` gera o valor Base64 de `WrappedScopeKey` durante provisionamento/rotação. Faça isso uma vez, guarde apenas o valor protegido em configuração segura e disponibilize a mesma época aos producers e consumers autorizados. Uma cópia do valor protegido acompanha cada mensagem no modo `PerScope`, mas não há chamada KMS/Key Vault por evento. A primeira utilização por processo e época faz uma operação de unwrap. Réplicas recém-iniciadas também precisam desse unwrap; autoscaling e reinícios, portanto, aumentam a contagem de chamadas de unwrap.

```csharp
var wrappedKey = await dataKeyProvider.CreateWrappedScopeKeyAsync(
    keyId,
    "positions",
    cancellationToken);
```

Use um `keyId` novo para cada rotação. Enquanto houver eventos sujeitos a replay, mantenha no consumer os key IDs antigos permitidos:

```csharp
scope.AllowKeyId("positions-v2");
```

O `keyId` configurado é permitido automaticamente. O envelope informa provedor, modo, key ID e versão do formato; o consumer aceita somente IDs configurados.

## Formato e auditoria

O payload é serializado, derivado com HKDF-SHA-256 e cifrado com AES-256-GCM. O nonce é aleatório por evento. O AAD autentica escopo, tópico, `eventId`, `entityId`, `Version`, timestamp, modo e metadados de chave. Alterar esses campos causa falha de autenticação.

`protection.fingerprint` é um HMAC-SHA-256 derivado de chave por evento, não um hash público do payload. Pode ser comparado entre cópias do mesmo evento para auditoria sem expor um hash de baixa entropia sujeito a adivinhação. Registre `eventId`, `Version` e o fingerprint; não registre plaintext ou DEK. O fingerprint também é autenticado pelo AES-GCM.

## Migração e falhas

`RequireEncryptedPayloads = false` aceita eventos antigos em claro e eventos cifrados. Ative essa opção nos consumers antes de habilitar o producer, depois mude para `true` quando não houver mais eventos em claro. O producer cifra apenas escopos explicitamente configurados. Se um escopo exigir cifragem, mas não estiver configurado, a publicação falha.

Falha de Generate/Wrap/Unwrap não faz fallback para plaintext. No producer, o evento não entra na outbox; no consumer, a mensagem fica sem commit para retry. Envelope cifrado inválido ou metadado não permitido é rejeitado como mensagem inválida.

A outbox, broker e backups ficam protegidos, mas a projeção após a decifragem permanece em claro nos stores atuais. O cache e o banco do consumer precisam de controles próprios se estiverem fora da fronteira confiável.
