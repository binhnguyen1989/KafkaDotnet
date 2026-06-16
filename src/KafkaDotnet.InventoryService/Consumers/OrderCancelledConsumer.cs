using Confluent.SchemaRegistry;
using Dapper;
using KafkaDotnet.Contracts;
using KafkaDotnet.Contracts.Events;
using KafkaDotnet.Infrastructure.Kafka.Consumer;
using KafkaDotnet.Infrastructure.Kafka.Topics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Npgsql;
using System.Text.Json;

namespace KafkaDotnet.InventoryService.Consumers;

/// <summary>
/// Releases inventory reservations when an order is cancelled.
///
/// This is the saga compensation step for inventory — without it, cancelled
/// orders leave inventory permanently decremented, causing the "products
/// unavailable" symptom even when no confirmed order holds the stock.
///
/// Uses natural idempotency (ON CONFLICT DO NOTHING on reservations update)
/// combined with Redis idempotency on the consumer level.
/// </summary>
public sealed class OrderCancelledConsumer(
    IServiceScopeFactory scopeFactory,
    IOptions<KafkaOptions> kafkaOptions,
    ISchemaRegistryClient schemaRegistry,
    PartitionMigrationState migrationState,
    ILogger<OrderCancelledConsumer> logger
) : KafkaConsumerBase<OrderCancelledIntegrationEvent>(
    scopeFactory, kafkaOptions, schemaRegistry, migrationState, logger)
{
    protected override string Topic           => KafkaTopics.OrdersCancelled;
    protected override string ConsumerGroupId => ConsumerGroups.InventoryService;
    protected override bool UseDbIdempotency  => false; // release is idempotent

    protected override async Task HandleAsync(
        IServiceProvider services,
        OrderCancelledIntegrationEvent evt,
        CancellationToken ct)
    {
        var dataSource = services.GetRequiredService<NpgsqlDataSource>();
        await using var conn = await dataSource.OpenConnectionAsync(ct);
        await using var tx   = await conn.BeginTransactionAsync(ct);

        try
        {
            // Find all active reservations for this order
            var reservations = (await conn.QueryAsync<ReservationRow>(
                """
                SELECT id, product_id AS ProductId, quantity
                FROM inventory_reservations
                WHERE order_id = @OrderId AND released_at IS NULL
                FOR UPDATE
                """,
                new { OrderId = evt.AggregateId },
                transaction: tx)).ToList();

            if (reservations.Count == 0)
            {
                await tx.RollbackAsync(ct);
                logger.LogDebug(
                    "No active reservations for cancelled order {OrderId} — nothing to release",
                    evt.AggregateId);
                return;
            }

            foreach (var r in reservations)
            {
                // Return stock
                await conn.ExecuteAsync(
                    """
                    UPDATE inventory
                    SET quantity   = quantity + @Qty,
                        updated_at = NOW()
                    WHERE product_id = @ProductId
                    """,
                    new { Qty = r.Quantity, r.ProductId },
                    transaction: tx);

                // Mark released
                await conn.ExecuteAsync(
                    "UPDATE inventory_reservations SET released_at = NOW() WHERE id = @Id",
                    new { r.Id },
                    transaction: tx);
            }

            await tx.CommitAsync(ct);

            logger.LogInformation(
                "Released {Count} reservation(s) for cancelled order {OrderId}",
                reservations.Count, evt.AggregateId);
        }
        catch
        {
            await tx.RollbackAsync(ct);
            throw;
        }
    }

    private sealed record ReservationRow(Guid Id, string ProductId, int Quantity);
}
