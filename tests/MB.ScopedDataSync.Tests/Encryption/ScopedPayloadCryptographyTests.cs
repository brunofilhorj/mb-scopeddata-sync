using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using MB.ScopedDataSync.Encryption;
using MB.ScopedDataSync.Abstractions.Reading;
using MB.ScopedDataSync.Caching.InMemory.DependencyInjection;
using MB.ScopedDataSync.Consumer.DependencyInjection;
using MB.ScopedDataSync.Messaging.Aws.DependencyInjection;
using MB.ScopedDataSync.Messaging.Aws.Dispatch;
using MB.ScopedDataSync.Messaging.Aws.Hosting;
using MB.ScopedDataSync.Messaging.Kafka.DependencyInjection;
using MB.ScopedDataSync.Messaging.Kafka.Dispatch;
using MB.ScopedDataSync.Messaging.Kafka.Hosting;
using MB.ScopedDataSync.Producer.Outbox;
using MB.ScopedDataSync.Producer.Publishing;
using MB.ScopedDataSync.Tests.Support;
using Microsoft.Extensions.DependencyInjection;

namespace MB.ScopedDataSync.Tests.Encryption;

public sealed class ScopedPayloadCryptographyTests
{
    [Fact]
    public async Task Per_event_mode_round_trips_and_rejects_modified_authenticated_metadata()
    {
        var keyProvider = new TestDataKeyProvider();
        using var cryptography = CreateCryptography(EncryptionMode.PerEvent, keyProvider);
        var eventId = Guid.CreateVersion7();
        var occurredAt = DateTimeOffset.UtcNow;
        var plaintext = Encoding.UTF8.GetBytes("""{"symbol":"PETR4"}""");
        using var prepared = await cryptography.PrepareAsync("positions", CancellationToken.None);
        var encrypted = prepared!.Encrypt(
            plaintext,
            "entity.positions",
            eventId,
            "inv-1",
            7,
            occurredAt);
        var ciphertext = JsonDocument.Parse(encrypted.PayloadJson).RootElement.GetString()!;

        var decrypted = await cryptography.DecryptAsync(
            "positions",
            "entity.positions",
            eventId,
            "inv-1",
            7,
            occurredAt,
            ciphertext,
            encrypted.ProtectionJson,
            CancellationToken.None);
        Assert.Equal(plaintext, decrypted);
        CryptographicOperations.ZeroMemory(decrypted);

        await Assert.ThrowsAnyAsync<CryptographicException>(() => cryptography.DecryptAsync(
            "positions",
            "entity.positions",
            eventId,
            "inv-attacker",
            7,
            occurredAt,
            ciphertext,
            encrypted.ProtectionJson,
            CancellationToken.None));
        Assert.Equal(2, keyProvider.UnwrapCalls);
    }

    [Fact]
    public async Task Per_scope_mode_unwraps_once_per_process_and_keeps_ciphertext_replayable()
    {
        var keyProvider = new TestDataKeyProvider();
        var wrappedScopeKey = await keyProvider.CreateWrappedScopeKeyAsync(
            "profile-v3",
            "profile",
            CancellationToken.None);
        using var producer = CreateCryptography(
            EncryptionMode.PerScope,
            keyProvider,
            wrappedScopeKey);
        using var consumer = CreateCryptography(
            EncryptionMode.PerScope,
            keyProvider,
            wrappedScopeKey);
        var occurredAt = DateTimeOffset.UtcNow;
        var plaintext = Encoding.UTF8.GetBytes("""{"name":"Ana"}""");
        var encryptedEvents = new List<(Guid EventId, ProtectedPayload Payload)>();

        for (var version = 1; version <= 3; version++)
        {
            using var prepared = await producer.PrepareAsync("profile", CancellationToken.None);
            var eventId = Guid.CreateVersion7();
            encryptedEvents.Add((eventId, prepared!.Encrypt(
                plaintext,
                "entity.profile",
                eventId,
                "customer-42",
                version,
                occurredAt)));
        }

        Assert.Equal(1, keyProvider.UnwrapCalls);
        foreach (var (eventId, encrypted) in encryptedEvents)
        {
            var ciphertext = JsonDocument.Parse(encrypted.PayloadJson).RootElement.GetString()!;
            var decrypted = await consumer.DecryptAsync(
                "profile",
                "entity.profile",
                eventId,
                "customer-42",
                encryptedEvents.IndexOf((eventId, encrypted)) + 1,
                occurredAt,
                ciphertext,
                encrypted.ProtectionJson,
                CancellationToken.None);
            Assert.Equal(plaintext, decrypted);
            CryptographicOperations.ZeroMemory(decrypted);
        }

        Assert.Equal(2, keyProvider.UnwrapCalls);
    }

    [Fact]
    public async Task Producer_persists_only_ciphertext_when_encryption_is_enabled()
    {
        var keyProvider = new TestDataKeyProvider();
        using var cryptography = CreateCryptography(EncryptionMode.PerEvent, keyProvider);
        var outbox = new InMemoryEventOutbox();
        var publisher = new ScopedEventPublisher(outbox, TimeProvider.System, cryptography);

        var published = await publisher.PublishAsync(
            new PublishEntityEventRequest<PositionSnapshot>(
                "inv-1",
                "positions",
                "entity.positions",
                new PositionSnapshot("SECRET-SYMBOL", 123)));
        var stored = Assert.Single(outbox.Events);
        var message = OutboxKafkaMessage.Create(published);

        Assert.NotNull(stored.ProtectionJson);
        Assert.DoesNotContain("SECRET-SYMBOL", stored.PayloadJson, StringComparison.Ordinal);
        Assert.DoesNotContain("SECRET-SYMBOL", message.Value, StringComparison.Ordinal);
        Assert.Contains("protection", message.Value, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Kafka_consumer_decrypts_before_applying_and_requires_encryption_when_configured()
    {
        var keyProvider = new TestDataKeyProvider();
        using var producerCryptography = CreateCryptography(EncryptionMode.PerEvent, keyProvider);
        var outbox = new InMemoryEventOutbox();
        var publisher = new ScopedEventPublisher(outbox, TimeProvider.System, producerCryptography);
        var published = await publisher.PublishAsync(
            new PublishEntityEventRequest<PositionSnapshot>(
                "inv-1",
                "positions",
                "entity.positions",
                new PositionSnapshot("PETR4", 10)));
        var message = OutboxKafkaMessage.Create(published);

        var services = new ServiceCollection();
        services.AddSingleton<IDataKeyProvider>(keyProvider);
        services.AddScopedDataSyncEncryption(encryption =>
        {
            encryption.RequireEncryptedPayloads = true;
            encryption.ForScope("positions", options =>
            {
                options.Mode = EncryptionMode.PerEvent;
                options.KeyProvider = keyProvider.Name;
                options.KeyId = "positions-v1";
            });
        });
        services.AddScopedDataSync<PositionSnapshot>(builder =>
        {
            builder.WithScope("positions");
            builder.UseInMemoryCache();
            builder.FromKafkaTopic("entity.positions");
        });
        await using var serviceProvider = services.BuildServiceProvider();
        var binding = Assert.Single(serviceProvider.GetServices<IKafkaTopicBinding>());

        var decision = await binding.HandleAsync(serviceProvider, message.Value, CancellationToken.None);
        var read = await serviceProvider.GetRequiredService<IScopeReader<PositionSnapshot>>()
            .ReadAsync("inv-1");

        Assert.Equal(KafkaCommitDecision.Commit, decision);
        Assert.Equal(new PositionSnapshot("PETR4", 10), read.Data);
    }

    [Fact]
    public async Task Producer_does_not_append_plaintext_when_key_generation_fails()
    {
        var keyProvider = new TestDataKeyProvider { FailGenerate = true };
        using var cryptography = CreateCryptography(EncryptionMode.PerEvent, keyProvider);
        var outbox = new InMemoryEventOutbox();
        var publisher = new ScopedEventPublisher(outbox, TimeProvider.System, cryptography);

        await Assert.ThrowsAsync<PayloadKeyProviderException>(() => publisher.PublishAsync(
            new PublishEntityEventRequest<PositionSnapshot>(
                "inv-1",
                "positions",
                "entity.positions",
                new PositionSnapshot("PETR4", 10))));

        Assert.Empty(outbox.Events);
    }

    [Fact]
    public async Task Consumer_rejects_plaintext_when_encryption_is_required()
    {
        var services = new ServiceCollection();
        services.AddScopedDataSyncEncryption(encryption =>
        {
            encryption.RequireEncryptedPayloads = true;
            encryption.ForScope("positions", options =>
            {
                options.Mode = EncryptionMode.PerEvent;
                options.KeyProvider = "Test";
                options.KeyId = "positions-v1";
            });
        });
        services.AddScopedDataSync<PositionSnapshot>(builder =>
        {
            builder.WithScope("positions");
            builder.UseInMemoryCache();
            builder.FromKafkaTopic("entity.positions");
        });
        await using var serviceProvider = services.BuildServiceProvider();
        var binding = Assert.Single(serviceProvider.GetServices<IKafkaTopicBinding>());
        var plaintextMessage = JsonSerializer.Serialize(new
        {
            entityId = "inv-1",
            scope = "positions",
            version = 1,
            occurredAtUtc = DateTimeOffset.UtcNow,
            payload = new PositionSnapshot("PETR4", 10)
        });

        var decision = await binding.HandleAsync(serviceProvider, plaintextMessage, CancellationToken.None);
        var read = await serviceProvider.GetRequiredService<IScopeReader<PositionSnapshot>>()
            .ReadAsync("inv-1");

        Assert.Equal(KafkaCommitDecision.Commit, decision);
        Assert.Null(read.Data);
        Assert.Equal(1, read.Freshness.ConsecutiveFailures);
    }

    [Fact]
    public async Task Sqs_consumer_decrypts_the_sns_message_before_applying()
    {
        const string topic = "arn:aws:sns:us-east-1:123456789012:entity-positions";
        var keyProvider = new TestDataKeyProvider();
        using var producerCryptography = CreateCryptography(EncryptionMode.PerEvent, keyProvider);
        var outbox = new InMemoryEventOutbox();
        var publisher = new ScopedEventPublisher(outbox, TimeProvider.System, producerCryptography);
        var published = await publisher.PublishAsync(
            new PublishEntityEventRequest<PositionSnapshot>(
                "inv-1",
                "positions",
                topic,
                new PositionSnapshot("PETR4", 10)));
        var message = OutboxKafkaMessage.Create(published);

        var services = new ServiceCollection();
        services.AddSingleton<IDataKeyProvider>(keyProvider);
        services.AddScopedDataSyncEncryption(encryption =>
        {
            encryption.RequireEncryptedPayloads = true;
            encryption.ForScope("positions", options =>
            {
                options.Mode = EncryptionMode.PerEvent;
                options.KeyProvider = keyProvider.Name;
                options.KeyId = "positions-v1";
            });
        });
        services.AddScopedDataSync<PositionSnapshot>(builder =>
        {
            builder.WithScope("positions");
            builder.UseInMemoryCache();
            builder.FromSqsQueue("https://sqs.us-east-1.amazonaws.com/123456789012/positions");
        });
        await using var serviceProvider = services.BuildServiceProvider();
        var binding = Assert.Single(serviceProvider.GetServices<ISqsQueueBinding>());

        var decision = await binding.HandleAsync(
            serviceProvider,
            SnsNotification(topic, message.Value),
            CancellationToken.None);
        var read = await serviceProvider.GetRequiredService<IScopeReader<PositionSnapshot>>()
            .ReadAsync("inv-1");

        Assert.Equal(SqsCommitDecision.Delete, decision);
        Assert.Equal(new PositionSnapshot("PETR4", 10), read.Data);
    }

    [Fact]
    public async Task Sqs_consumer_rejects_plaintext_when_encryption_is_required()
    {
        const string topic = "arn:aws:sns:us-east-1:123456789012:entity-positions";
        var services = new ServiceCollection();
        services.AddScopedDataSyncEncryption(encryption =>
        {
            encryption.RequireEncryptedPayloads = true;
            encryption.ForScope("positions", options =>
            {
                options.Mode = EncryptionMode.PerEvent;
                options.KeyProvider = "Test";
                options.KeyId = "positions-v1";
            });
        });
        services.AddScopedDataSync<PositionSnapshot>(builder =>
        {
            builder.WithScope("positions");
            builder.UseInMemoryCache();
            builder.FromSqsQueue("https://sqs.us-east-1.amazonaws.com/123456789012/positions");
        });
        await using var serviceProvider = services.BuildServiceProvider();
        var binding = Assert.Single(serviceProvider.GetServices<ISqsQueueBinding>());
        var plaintextMessage = JsonSerializer.Serialize(new
        {
            entityId = "inv-1",
            scope = "positions",
            version = 1,
            occurredAtUtc = DateTimeOffset.UtcNow,
            payload = new PositionSnapshot("PETR4", 10)
        });

        var decision = await binding.HandleAsync(
            serviceProvider,
            SnsNotification(topic, plaintextMessage),
            CancellationToken.None);
        var read = await serviceProvider.GetRequiredService<IScopeReader<PositionSnapshot>>()
            .ReadAsync("inv-1");

        Assert.Equal(SqsCommitDecision.Delete, decision);
        Assert.Null(read.Data);
        Assert.Equal(1, read.Freshness.ConsecutiveFailures);
    }

    private static string SnsNotification(string topicArn, string message)
        => JsonSerializer.Serialize(new
        {
            Type = "Notification",
            TopicArn = topicArn,
            Message = message
        });

    private static ScopedPayloadCryptography CreateCryptography(
        EncryptionMode mode,
        IDataKeyProvider provider,
        string? wrappedScopeKey = null)
    {
        var options = new ScopedDataSyncEncryptionOptions();
        options.ForScope("positions", configure =>
        {
            configure.Mode = mode;
            configure.KeyProvider = provider.Name;
            configure.KeyId = "positions-v1";
            configure.WrappedScopeKey = wrappedScopeKey;
        });
        options.ForScope("profile", configure =>
        {
            configure.Mode = mode;
            configure.KeyProvider = provider.Name;
            configure.KeyId = "profile-v3";
            configure.WrappedScopeKey = wrappedScopeKey;
        });
        return new ScopedPayloadCryptography(new ScopedDataSyncEncryptionRegistration(options), [provider]);
    }

    private sealed class TestDataKeyProvider : IDataKeyProvider
    {
        private int _unwrapCalls;

        public string Name => "Test";

        public int UnwrapCalls => _unwrapCalls;

        public bool FailGenerate { get; init; }

        public Task<ProtectedDataKey> GenerateAndWrapAsync(
            string keyId,
            string scope,
            CancellationToken cancellationToken)
        {
            if (FailGenerate)
            {
                throw new PayloadKeyProviderException(
                    Name,
                    new IOException("Test key service unavailable."));
            }

            var key = RandomNumberGenerator.GetBytes(32);
            return Task.FromResult(new ProtectedDataKey(key, key.ToArray()));
        }

        public Task<byte[]> UnwrapAsync(
            string keyId,
            string scope,
            string purpose,
            ReadOnlyMemory<byte> wrappedKey,
            CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref _unwrapCalls);
            return Task.FromResult(wrappedKey.ToArray());
        }

        public async Task<byte[]> GenerateAndWrapScopeKeyAsync(
            string keyId,
            string scope,
            CancellationToken cancellationToken)
        {
            using var generated = await GenerateAndWrapAsync(keyId, scope, cancellationToken);
            return generated.WrappedKey.ToArray();
        }
    }
}
