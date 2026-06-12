using System.Text.Json;
using KafkaDotnet.SharedKernel.Abstractions;
using KafkaDotnet.Infrastructure.Persistence;

namespace KafkaDotnet.Infrastructure.Kafka.Outbox;

// ── Entities ──────────────────────────────────────────────────────────────────

public sealed class OutboxMessage
{
    public Guid Id { get; init; }
    public string AggregateId { get; init; } = default!;
    public string EventType { get; init; } = default!;
    public string Payload { get; init; } = default!;
    public DateTime OccurredOn { get; init; }
    public DateTime? ProcessedAt { get; set; }
    public string? Error { get; set; }
    public int RetryCount { get; set; }
}

public sealed class ProcessedMessage
{
    public string ConsumerGroup { get; init; } = default!;
    public Guid EventId { get; init; }
    public DateTime ProcessedAt { get; init; }
}

// ── Outbox writer ─────────────────────────────────────────────────────────────

public sealed class OutboxWriter(AppDbContext db) : IOutboxWriter
{
    public async Task WriteAsync(IIntegrationEvent integrationEvent, CancellationToken ct = default)
    {
        var message = new OutboxMessage
        {
            Id = Guid.NewGuid(),
            AggregateId = integrationEvent.AggregateId,
            EventType = integrationEvent.EventType,
            Payload = JsonSerializer.Serialize(integrationEvent, integrationEvent.GetType()),
            OccurredOn = integrationEvent.OccurredOn
        };

        await db.OutboxMessages.AddAsync(message, ct);
        // NOTE: caller (SaveChangesAsync) commits the transaction — atomic with aggregate write
    }
}
