using Confluent.SchemaRegistry;
using Dapper;
using KafkaDotnet.Contracts;
using KafkaDotnet.Contracts.Events;
using KafkaDotnet.Infrastructure.Idempotency;
using KafkaDotnet.Infrastructure.Kafka.Consumer;
using KafkaDotnet.Infrastructure.Kafka.Topics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Npgsql;

namespace KafkaDotnet.InventoryService.Consumers;

/// <summary>
/// Releases inventory reserved for an order when payment fails.
///
/// Uses DB-level idempotency — incrementing stock is NOT naturally idempotent.
/// Duplicate processing would double-add stock back to inventory.
///
/// The consumer group is "inventory-service-payment-failed" (separate from
/// "inventory-service" used for reservation) so both consumers can subscribe
/// independently with their own offsets.
/// </summary>
public sealed class PaymentFailedInventoryReleaseConsumer(
    IServiceScopeFactory scopeFactory,
    IOptions<KafkaOptions> kafkaOptions,
    ISchemaRegistryClient schemaRegistry,
    PartitionMigrationState migrationState,
    ILogger<PaymentFailedInventoryReleaseConsumer> logger
) : KafkaConsumerBase<PaymentFailedIntegrationEvent>(
    scopeFactory, kafkaOptions, schemaRegistry, migrationState, logger)
{
    protected override string Topic           => KafkaTopics.PaymentFailed;
    protected override string ConsumerGroupId => "inventory-service-payment-failed";
    protected override bool UseDbIdempotency  => true; // stock increment is NOT idempotent

    protected override async Task HandleAsync(
        IServiceProvider services,
        PaymentFailedIntegrationEvent evt,
        CancellationToken ct)
    {
        var dataSource = services.GetRequiredService<NpgsqlDataSource>();

        await using var conn = await dataSource.OpenConnectionAsync(ct);
        await using var tx   = await conn.BeginTransactionAsync(ct);

        try
        {
            // Idempotency — same TX as stock release
            var idempotency = services.GetRequiredKeyedService<IIdempotencyService>("db")
                as DbIdempotencyService
                ?? throw new InvalidOperationException("Expected DbIdempotencyService");

            bool isNew = await idempotency.TryMarkProcessedAsync(
                ConsumerGroupId, evt.EventId, conn, tx, ct);

            if (!isNew)
            {
                await tx.RollbackAsync(ct);
                return;
            }

            // Look up the reservation to know what to release
            // In production: store reservation details in a separate table keyed by OrderId
            // Here we query the inventory reserved event payload from the outbox or a read model
            var reservedItems = await conn.QueryAsync<(string ProductId, int Quantity)>(
                """
                SELECT product_id, quantity
                FROM inventory_reservations
                WHERE order_id = @OrderId
                """,
                new { OrderId = evt.OrderId }, transaction: tx);

            foreach (var (productId, quantity) in reservedItems)
            {
                await conn.ExecuteAsync(
                    """
                    UPDATE inventory
                    SET quantity   = quantity + @Qty,
                        updated_at = NOW()
                    WHERE product_id = @ProductId
                    """,
                    new { Qty = quantity, ProductId = productId }, transaction: tx);

                logger.LogInformation(
                    "Released {Qty} units of {ProductId} for failed order {OrderId}",
                    quantity, productId, evt.OrderId);
            }

            // Remove the reservation record
            await conn.ExecuteAsync(
                "DELETE FROM inventory_reservations WHERE order_id = @OrderId",
                new { OrderId = evt.OrderId }, transaction: tx);

            await tx.CommitAsync(ct);
        }
        catch
        {
            await tx.RollbackAsync(ct);
            throw;
        }
    }
}
