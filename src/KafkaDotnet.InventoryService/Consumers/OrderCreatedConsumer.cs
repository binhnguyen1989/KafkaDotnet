using Confluent.SchemaRegistry;
using Dapper;
using KafkaDotnet.Contracts;
using KafkaDotnet.Contracts.Events;
using KafkaDotnet.Infrastructure.Idempotency;
using KafkaDotnet.Infrastructure.Kafka.Consumer;
using KafkaDotnet.Infrastructure.Kafka.Topics;
using KafkaDotnet.SharedKernel.Abstractions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Npgsql;
using System.Text.Json;

namespace KafkaDotnet.InventoryService.Consumers;

/// <summary>
/// Consumes orders.created and reserves inventory.
///
/// ── Root cause of "unavailability of ordered products" ──────────────────────
/// Previous implementation:
///   1. Decrement inventory (UPDATE inventory SET quantity = quantity - N)
///   2. [pod crash here]
///   3. Write outbox row (never happens)
///
/// The decrement is permanent. The saga never progresses. Products are gone
/// from stock with no order ever confirmed. Stock shows as unavailable.
///
/// ── Fix: three-row atomic write in a single DB transaction ──────────────────
///   1. DB idempotency row  (processed_messages)
///   2. Reservation row     (inventory_reservations)  ← new
///   3. Inventory decrement (inventory SET quantity = quantity - N)
///   4. Outbox row          (outbox_messages)
///
/// All four happen in ONE transaction. If the pod crashes at any point:
///   - If TX not committed: nothing happened. Kafka retries the message.
///   - If TX committed but outbox relay crashes: relay restarts, picks up the
///     outbox row via unclaimed-rows-expiry, publishes the event.
///   - In both cases: inventory_reservations can be reconciled to detect orphans.
///
/// ── Inventory lock strategy ──────────────────────────────────────────────────
/// SELECT ... FOR UPDATE on individual product rows (not the whole table).
/// Under high load, concurrent orders for DIFFERENT products don't block each other.
/// Concurrent orders for the SAME product serialise — correct and unavoidable.
/// Deadlock risk is eliminated by always locking products in (product_id ASC) order.
/// </summary>
public sealed class OrderCreatedConsumer(
    IServiceScopeFactory scopeFactory,
    IOptions<KafkaOptions> kafkaOptions,
    ISchemaRegistryClient schemaRegistry,
    PartitionMigrationState migrationState,
    ILogger<OrderCreatedConsumer> logger
) : KafkaConsumerBase<OrderCreatedIntegrationEvent>(
    scopeFactory, kafkaOptions, schemaRegistry, migrationState, logger)
{
    protected override string Topic           => KafkaTopics.OrdersCreated;
    protected override string ConsumerGroupId => ConsumerGroups.InventoryService;
    protected override bool UseDbIdempotency  => true;

    protected override async Task HandleAsync(
        IServiceProvider services,
        OrderCreatedIntegrationEvent evt,
        CancellationToken ct)
    {
        var dataSource = services.GetRequiredService<NpgsqlDataSource>();
        var idempotency = services.GetRequiredKeyedService<IIdempotencyService>("db")
            as DbIdempotencyService
            ?? throw new InvalidOperationException("Expected DbIdempotencyService");

        await using var conn = await dataSource.OpenConnectionAsync(ct);
        await using var tx   = await conn.BeginTransactionAsync(ct);

        try
        {
            // ── 1. Idempotency ────────────────────────────────────────────────
            bool isNew = await idempotency.TryMarkProcessedAsync(
                ConsumerGroupId, evt.EventId, conn, tx, ct);

            if (!isNew)
            {
                await tx.RollbackAsync(ct);
                logger.LogDebug("Duplicate OrderCreated {EventId} — skipping", evt.EventId);
                return;
            }

            // ── 2. Lock inventory rows in deterministic order (prevents deadlock)
            var productIds = evt.LineItems
                .Select(l => l.ProductId)
                .OrderBy(id => id)  // ALWAYS ascending — deadlock prevention
                .ToList();

            var stocks = (await conn.QueryAsync<StockRow>(
                """
                SELECT product_id AS ProductId, quantity
                FROM inventory
                WHERE product_id = ANY(@ProductIds)
                ORDER BY product_id ASC
                FOR UPDATE
                """,
                new { ProductIds = productIds.ToArray() },
                transaction: tx))
                .ToDictionary(r => r.ProductId);

            // ── 3. Check availability ─────────────────────────────────────────
            var insufficientItems = evt.LineItems
                .Where(item => !stocks.TryGetValue(item.ProductId, out var s)
                               || s.Quantity < item.Quantity)
                .ToList();

            IIntegrationEvent outcomeEvent;

            if (insufficientItems.Count > 0)
            {
                var reason = $"Insufficient stock: " +
                    string.Join(", ", insufficientItems.Select(i =>
                        $"{i.ProductId} (need {i.Quantity}, have {stocks.GetValueOrDefault(i.ProductId)?.Quantity ?? 0})"));

                outcomeEvent = new InventoryReservationFailedIntegrationEvent(
                    Guid.NewGuid(), evt.AggregateId, DateTime.UtcNow,
                    evt.AggregateId, reason);

                logger.LogWarning(
                    "Reservation failed for order {OrderId}: {Reason}",
                    evt.AggregateId, reason);
            }
            else
            {
                // ── 4. Atomic: batch decrement + batch reservation rows ────────
                // ROOT CAUSE FIX (Cause 2): replaced N×2 sequential SQL calls with
                // two batch SQL statements using unnest(). An order with 10 items
                // previously made 20 sequential round-trips (~40ms). Now: 2 round-trips.
                var reservedItems = evt.LineItems
                    .Select(l => new ReservedItemDto(l.ProductId, l.Quantity))
                    .ToList();

                var productIdsArr  = evt.LineItems.Select(l => l.ProductId).ToArray();
                var quantitiesArr  = evt.LineItems.Select(l => l.Quantity).ToArray();

                // Batch inventory decrement — single SQL call for all items
                await conn.ExecuteAsync(
                    """
                    UPDATE inventory AS i
                    SET quantity   = i.quantity - u.qty,
                        updated_at = NOW()
                    FROM unnest(@ProductIds::text[], @Quantities::int[]) AS u(product_id, qty)
                    WHERE i.product_id = u.product_id
                    """,
                    new { ProductIds = productIdsArr, Quantities = quantitiesArr },
                    transaction: tx);

                // Batch reservation insert — single SQL call for all items
                await conn.ExecuteAsync(
                    """
                    INSERT INTO inventory_reservations (order_id, product_id, quantity, reserved_at)
                    SELECT @OrderId, u.product_id, u.qty, NOW()
                    FROM unnest(@ProductIds::text[], @Quantities::int[]) AS u(product_id, qty)
                    ON CONFLICT (order_id, product_id) DO NOTHING
                    """,
                    new { OrderId = evt.AggregateId, ProductIds = productIdsArr, Quantities = quantitiesArr },
                    transaction: tx);

                outcomeEvent = new InventoryReservedIntegrationEvent(
                    Guid.NewGuid(), evt.AggregateId, DateTime.UtcNow,
                    evt.AggregateId, reservedItems);

                logger.LogInformation(
                    "Inventory reserved for order {OrderId} — {Count} item(s)",
                    evt.AggregateId, reservedItems.Count);
            }

            // ── 5. Outbox row (same TX — atomically with decrement) ───────────
            await conn.ExecuteAsync(
                """
                INSERT INTO outbox_messages
                    (id, aggregate_id, event_type, payload, occurred_on)
                VALUES (@Id, @AggregateId, @EventType, @Payload::jsonb, @OccurredOn)
                """,
                new
                {
                    Id          = Guid.NewGuid(),
                    outcomeEvent.AggregateId,
                    outcomeEvent.EventType,
                    Payload     = JsonSerializer.Serialize(outcomeEvent, outcomeEvent.GetType()),
                    outcomeEvent.OccurredOn
                },
                transaction: tx);

            await tx.CommitAsync(ct);
        }
        catch
        {
            await tx.RollbackAsync(ct);
            throw;
        }
    }

    private sealed record StockRow(string ProductId, int Quantity);
}
