using MB.ScopedDataSync.Producer.Outbox;
using MB.ScopedDataSync.Encryption;
using System.Security.Cryptography;
using System.Text;

namespace MB.ScopedDataSync.Producer.Publishing;

public sealed class ScopedEventPublisher(
    IEventOutbox outbox,
    TimeProvider timeProvider,
    ScopedPayloadCryptography? cryptography = null)
    : IScopedEventPublisher
{
    public async Task<PublishedScopedEvent> PublishAsync<TPayload>(
        PublishEntityEventRequest<TPayload> request,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        SyncNameRules.ThrowIfInvalidEntityId(request.EntityId);
        SyncNameRules.ThrowIfInvalidScope(request.Scope);
        if (string.IsNullOrWhiteSpace(request.Topic) || request.Topic.AsSpan().ContainsAny("{} \t\r\n"))
        {
            throw new ArgumentException("A Kafka topic is required and cannot contain braces or whitespace.", nameof(request));
        }

        var payloadJson = PayloadNormalizer.ToJson(request.Payload);
        var occurredAt = (request.OccurredAtUtc ?? timeProvider.GetUtcNow()).ToUniversalTime();
        var eventId = Guid.CreateVersion7();
        var topic = request.Topic.Trim();
        var prepared = cryptography is null
            ? null
            : await cryptography.PrepareAsync(request.Scope, cancellationToken).ConfigureAwait(false);
        var payloadBytes = prepared is null ? null : Encoding.UTF8.GetBytes(payloadJson);
        var draft = new NewOutboxEvent(
            eventId,
            request.EntityId,
            request.Scope,
            topic,
            payloadJson,
            occurredAt)
        {
            PayloadFactory = prepared is null
                ? null
                : version => prepared.Encrypt(
                    payloadBytes!,
                    topic,
                    eventId,
                    request.EntityId,
                    version,
                    occurredAt)
        };

        try
        {
            return await outbox.AppendAsync(draft, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            if (payloadBytes is not null)
            {
                CryptographicOperations.ZeroMemory(payloadBytes);
            }

            prepared?.Dispose();
        }
    }
}
