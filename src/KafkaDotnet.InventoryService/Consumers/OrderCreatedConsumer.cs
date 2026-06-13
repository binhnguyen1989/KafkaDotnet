using Confluent.SchemaRegistry;
using KafkaDotnet.Infrastructure.Kafka.Topics;
using Dapper;
using KafkaDotnet.Contracts;
using KafkaDotnet.Contracts.Events;
using KafkaDotnet.Infrastructure.Idempotency;
using KafkaDotnet.Infrastructure.Kafka.Consumer;
using KafkaDotnet.Infrastructure.Kafka.Outbox;
using KafkaDotnet.SharedKernel.Abstractions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Npgsql;

namespace KafkaDotnet.InventoryService.Consumers;

/// <summary>
/// Consumes orders.created events and reserves inventory.
///
/// Uses DB-level idempotency (NOT Redis) because inventory decrement is not
/// naturally idempotent — duplicate processing would double-decrement stock.
///
/// Idempotency guarantee:
///   INSERT INTO processed_messages + UPDATE inventory happen in the same TX.
///   If the row already exists → ON CONFLICT DO NOTHING returns null → skip.
///   If Kafka offset is committed but the pod crashes before the TX commits:
///     message re-delivered, TX attempted again, ON CONFLICT skips it.
/// </summary>
public sealed class OrderCreatedConsumer(
    IServiceScopeFactory scopeFactory,
    IOptions<KafkaOptions> kafkaOptions,
    ISchemaRegistryClient schemaRegistry,
    PartitionMigrationState migrationState,
    ILogger<OrderCreatedConsumer> logger
) : KafkaConsumerBase<OrderCreatedIntegrationEvent>(scopeFactory, kafkaOptions, schemaRegistry, migrationState, logger)
{
    protected override string Topic => KafkaTopics.OrdersCreated;
    protected override string ConsumerGroupId => ConsumerGroups.InventoryService;
    protected override bool UseDbIdempotency => true; // ← DB TX idempotency

    protected override async Task HandleAsync(
        IServiceProvider services,
        OrderCreatedIntegrationEvent evt,
        CancellationToken ct)
    {
        var dataSource = services.GetRequiredService<NpgsqlDataSource>();

        await using var conn = await dataSource.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);

        try
        {
            // ── 1. Idempotency check (inside same TX) ─────────────────────────
            var idempotency = services.GetRequiredKeyedService<IIdempotencyService>("db")
                as DbIdempotencyService
                ?? throw new InvalidOperationException("Expected DbIdempotencyService");

            bool isNew = await idempotency.TryMarkProcessedAsync(
                ConsumerGroupId, evt.EventId, conn, tx, ct);

            if (!isNew)
            {
                await tx.RollbackAsync(ct);
                return; // duplicate — safe to skip
            }

            // ── 2. Reserve inventory ──────────────────────────────────────────
            var reservedItems = new List<ReservedItemDto>();
            bool allAvailable = true;

            foreach (var item in evt.LineItems)
            {
                // Pessimistic lock on the inventory row
                var stock = await conn.QuerySingleOrDefaultAsync<int?>(
                    "SELECT quantity FROM inventory WHERE product_id = @ProductId FOR UPDATE",
                    new { item.ProductId }, transaction: tx);

                if (stock is null || stock < item.Quantity)
                {
                    allAvailable = false;
                    logger.LogWarning("Insufficient stock for {ProductId}. Available={Stock}, Required={Qty}",
                        item.ProductId, stock, item.Quantity);
                    break;
                }

                await conn.ExecuteAsync(
                    "UPDATE inventory SET quantity = quantity - @Qty, updated_at = NOW() WHERE product_id = @ProductId",
                    new { Qty = item.Quantity, item.ProductId }, transaction: tx);

                reservedItems.Add(new ReservedItemDto(item.ProductId, item.Quantity));
            }

            // ── 3. Write outcome to outbox (same TX!) ─────────────────────────
            IIntegrationEvent outcomeEvent = allAvailable
                ? new InventoryReservedIntegrationEvent(
                    Guid.NewGuid(), evt.AggregateId, DateTime.UtcNow, evt.AggregateId, reservedItems)
                : new InventoryReservationFailedIntegrationEvent(
                    Guid.NewGuid(), evt.AggregateId, DateTime.UtcNow, evt.AggregateId, "Insufficient stock");

            await conn.ExecuteAsync(
                """
                INSERT INTO outbox_messages (id, aggregate_id, event_type, payload, occurred_on)
                VALUES (@Id, @AggregateId, @EventType, @Payload::jsonb, @OccurredOn)
                """,
                new
                {
                    Id = Guid.NewGuid(),
                    outcomeEvent.AggregateId,
                    outcomeEvent.EventType,
                    Payload = System.Text.Json.JsonSerializer.Serialize(outcomeEvent, outcomeEvent.GetType()),
                    outcomeEvent.OccurredOn
                },
                transaction: tx);

            // Write reservation rows for rollback on payment failure
            if (allAvailable)
            {
                foreach (var item in reservedItems)
                    await conn.ExecuteAsync(
                        "INSERT INTO inventory_reservations (order_id, product_id, quantity) 
                         VALUES (@OrderId, @ProductId, @Quantity) 
                         ON CONFLICT (order_id, product_id) WHERE released_at IS NULL DO NOTHING",
                        new { OrderId = evt.AggregateId, item.ProductId, item.Quantity },
                        transaction: tx);
            }

            await tx.CommitAsync(ct);

            logger.LogInformation(
                "Inventory {Result} for OrderId={OrderId}",
                allAvailable ? "reserved" : "reservation failed",
                evt.AggregateId);
        }
        catch
        {
            await tx.RollbackAsync(ct);
            throw; // re-throw → base class retry pipeline
        }
    }
}
