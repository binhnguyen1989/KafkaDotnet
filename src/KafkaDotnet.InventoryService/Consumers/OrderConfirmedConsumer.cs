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

namespace KafkaDotnet.InventoryService.Consumers;

/// <summary>
/// Marks inventory reservations as released (consumed) when an order is confirmed.
///
/// On saga success (order confirmed = payment captured), the reserved stock
/// is legitimately consumed — we mark the reservation as released so the
/// reconciliation job doesn't treat it as an orphan.
/// We do NOT return the stock — it was sold.
/// </summary>
public sealed class OrderConfirmedConsumer(
    IServiceScopeFactory scopeFactory,
    IOptions<KafkaOptions> kafkaOptions,
    ISchemaRegistryClient schemaRegistry,
    PartitionMigrationState migrationState,
    ILogger<OrderConfirmedConsumer> logger
) : KafkaConsumerBase<OrderConfirmedIntegrationEvent>(
    scopeFactory, kafkaOptions, schemaRegistry, migrationState, logger)
{
    protected override string Topic           => KafkaTopics.OrdersConfirmed;
    protected override string ConsumerGroupId => ConsumerGroups.InventoryService;
    protected override bool UseDbIdempotency  => false; // UPDATE is idempotent

    protected override async Task HandleAsync(
        IServiceProvider services,
        OrderConfirmedIntegrationEvent evt,
        CancellationToken ct)
    {
        var dataSource = services.GetRequiredService<NpgsqlDataSource>();
        await using var conn = await dataSource.OpenConnectionAsync(ct);

        // Mark reservations as released (sale finalised — stock stays decremented)
        var released = await conn.ExecuteAsync(
            """
            UPDATE inventory_reservations
            SET released_at = NOW()
            WHERE order_id    = @OrderId
              AND released_at IS NULL
            """,
            new { OrderId = evt.AggregateId });

        logger.LogInformation(
            "Marked {Count} reservation(s) as sold for confirmed order {OrderId}",
            released, evt.AggregateId);
    }
}
