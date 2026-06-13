using System.Text.Json;
using Confluent.Kafka;
using Dapper;
using KafkaDotnet.Contracts.Events;
using KafkaDotnet.Infrastructure.Kafka.Consumer;
using KafkaDotnet.SharedKernel.Abstractions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Npgsql;

namespace KafkaDotnet.Infrastructure.Kafka.Outbox;

/// <summary>
/// Background relay: polls unprocessed Outbox rows → produces to Kafka via Schema Registry →
/// marks processed.
///
/// The relay deserializes the stored JSON payload back to its concrete event type,
/// then hands it to IKafkaProducer (SchemaRegistryProducer) which:
///   1. Resolves the schema from the registry (cached after first call)
///   2. Validates the payload against the JSON Schema
///   3. Encodes as [0x00][schema-id][payload] (Confluent wire format)
///   4. Produces with Acks.All + EnableIdempotence
///
/// FOR UPDATE SKIP LOCKED: multiple relay pods run safely in parallel.
/// next_retry_after: exponential backoff (2^retry_count seconds) on failure.
/// </summary>
public sealed class OutboxRelayService(
    IServiceScopeFactory scopeFactory,
    IOptions<KafkaOptions> kafkaOptions,
    ILogger<OutboxRelayService> logger
) : BackgroundService
{
    private const int BatchSize  = 100;
    private const int DelayMs    = 500;
    private const int MaxRetries = 5;

    // Maps EventType string → concrete Type for deserialization dispatch
    private static readonly Dictionary<string, Type> EventTypeMap = new()
    {
        ["orders.created"]               = typeof(OrderCreatedIntegrationEvent),
        ["orders.cancelled"]             = typeof(OrderCancelledIntegrationEvent),
        ["orders.confirmed"]             = typeof(OrderConfirmedIntegrationEvent),
        ["inventory.reserved"]           = typeof(InventoryReservedIntegrationEvent),
        ["inventory.reservation-failed"] = typeof(InventoryReservationFailedIntegrationEvent),
        ["payment.requested"]            = typeof(PaymentRequestedIntegrationEvent),
        ["payment.authorised"]           = typeof(PaymentAuthorisedIntegrationEvent),
        ["payment.captured"]             = typeof(PaymentCapturedIntegrationEvent),
        ["payment.failed"]               = typeof(PaymentFailedIntegrationEvent),
        ["payment.refund-requested"]     = typeof(PaymentRefundRequestedIntegrationEvent),
        ["payment.refunded"]             = typeof(PaymentRefundedIntegrationEvent)
    };

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        logger.LogInformation("Outbox relay started");

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await RelayBatchAsync(stoppingToken);
            }
            catch (OperationCanceledException) { break; }
            catch (Exception ex)
            {
                logger.LogError(ex, "Outbox relay batch error — will retry after delay");
            }

            await Task.Delay(DelayMs, stoppingToken);
        }

        logger.LogInformation("Outbox relay stopped");
    }

    private async Task RelayBatchAsync(CancellationToken ct)
    {
        await using var scope = scopeFactory.CreateAsyncScope();
        var dataSource        = scope.ServiceProvider.GetRequiredService<NpgsqlDataSource>();
        var kafkaProducer     = scope.ServiceProvider.GetRequiredService<IKafkaProducer>();

        await using var conn = await dataSource.OpenConnectionAsync(ct);
        await using var tx   = await conn.BeginTransactionAsync(ct);

        const string pollSql = """
            SELECT id, aggregate_id AS AggregateId, event_type AS EventType,
                   payload, occurred_on AS OccurredOn, retry_count AS RetryCount
            FROM outbox_messages
            WHERE processed_at IS NULL
              AND retry_count < @MaxRetries
              AND next_retry_after <= NOW()
            ORDER BY occurred_on
            LIMIT @BatchSize
            FOR UPDATE SKIP LOCKED
        """;

        var messages = (await conn.QueryAsync<OutboxRow>(
            pollSql, new { MaxRetries, BatchSize }, transaction: tx)).ToList();

        if (messages.Count == 0)
        {
            await tx.RollbackAsync(ct);
            return;
        }

        logger.LogDebug("Relaying {Count} outbox messages", messages.Count);

        foreach (var msg in messages)
        {
            try
            {
                await ProduceViaSchemaRegistry(kafkaProducer, msg, ct);

                await conn.ExecuteAsync(
                    "UPDATE outbox_messages SET processed_at = @Now WHERE id = @Id",
                    new { Now = DateTime.UtcNow, msg.Id }, transaction: tx);

                logger.LogDebug("Relayed outbox {Id} → topic {Topic}", msg.Id, msg.EventType);
            }
            catch (Exception ex)
            {
                logger.LogWarning(ex, "Failed to relay outbox {Id} (retry={Retry})",
                    msg.Id, msg.RetryCount);

                await conn.ExecuteAsync(
                    """
                    UPDATE outbox_messages
                    SET retry_count      = retry_count + 1,
                        error            = @Error,
                        next_retry_after = NOW() + (INTERVAL '1 second' * POWER(2, retry_count))
                    WHERE id = @Id
                    """,
                    new { Error = ex.Message[..Math.Min(ex.Message.Length, 500)], msg.Id },
                    transaction: tx);
            }
        }

        await tx.CommitAsync(ct);
    }

    /// <summary>
    /// Deserializes the stored JSON string back to its concrete type,
    /// then calls the strongly-typed IKafkaProducer.ProduceAsync&lt;T&gt;
    /// so the Schema Registry serializer runs with full type information.
    /// </summary>
    private static async Task ProduceViaSchemaRegistry(
        IKafkaProducer producer,
        OutboxRow msg,
        CancellationToken ct)
    {
        if (!EventTypeMap.TryGetValue(msg.EventType, out var concreteType))
            throw new InvalidOperationException(
                $"No event type mapping for '{msg.EventType}'. " +
                "Add it to OutboxRelayService.EventTypeMap.");

        var evt = (IIntegrationEvent?)JsonSerializer.Deserialize(msg.Payload, concreteType)
            ?? throw new InvalidOperationException(
                $"Deserialized null for event type '{msg.EventType}'");

        // Use reflection to call the correct generic overload ProduceAsync<T>
        // The ProducerBuilder inside SchemaRegistryProducer caches per-type — no overhead after first call
        var produceMethod = typeof(IKafkaProducer)
            .GetMethod(nameof(IKafkaProducer.ProduceAsync))!
            .MakeGenericMethod(concreteType);

        // partitionKey = null → PartitionKeySelector decides based on event type
        var task = (Task)produceMethod.Invoke(producer, [msg.EventType, null, evt, ct])!;
        await task;
    }

    private sealed record OutboxRow(
        Guid Id, string AggregateId, string EventType,
        string Payload, DateTime OccurredOn, int RetryCount);
}
