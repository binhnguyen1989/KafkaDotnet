namespace KafkaDotnet.SharedKernel.Abstractions;

// ── Domain event marker ──────────────────────────────────────────────────────
public interface IDomainEvent : MediatR.INotification
{
    Guid EventId { get; }
    DateTime OccurredOn { get; }
}

// ── Integration event (crosses service boundaries via Kafka) ─────────────────
public interface IIntegrationEvent
{
    Guid EventId { get; }
    string EventType { get; }
    DateTime OccurredOn { get; }
    string AggregateId { get; }
}

// ── Outbox ───────────────────────────────────────────────────────────────────
public interface IOutboxWriter
{
    Task WriteAsync(IIntegrationEvent integrationEvent, CancellationToken ct = default);
}

// ── Kafka producer / consumer ────────────────────────────────────────────────
public interface IKafkaProducer
{
    /// <param name="partitionKey">
    /// Optional override for the partition routing key.
    /// null → PartitionKeySelector chooses based on event type (defaults to AggregateId).
    /// Explicit value → forces that key for murmur2 hashing.
    /// </param>
    Task ProduceAsync<T>(string topic, string? partitionKey, T message, CancellationToken ct = default)
        where T : class, IIntegrationEvent;
}

// ── Idempotency ───────────────────────────────────────────────────────────────
public interface IIdempotencyService
{
    /// <summary>Returns true if the message is NEW (not seen before). Marks it as processed.</summary>
    Task<bool> TryMarkProcessedAsync(string consumerGroup, Guid eventId, CancellationToken ct = default);
}

// ── Result<T> ────────────────────────────────────────────────────────────────
public class Result<T>
{
    public T? Value { get; }
    public bool IsSuccess { get; }
    public string? Error { get; }

    private Result(T value) { Value = value; IsSuccess = true; }
    private Result(string error) { Error = error; IsSuccess = false; }

    public static Result<T> Success(T value) => new(value);
    public static Result<T> Failure(string error) => new(error);
}

public class Result
{
    public bool IsSuccess { get; }
    public string? Error { get; }

    private Result(bool success, string? error) { IsSuccess = success; Error = error; }

    public static Result Success() => new(true, null);
    public static Result Failure(string error) => new(false, error);
}
