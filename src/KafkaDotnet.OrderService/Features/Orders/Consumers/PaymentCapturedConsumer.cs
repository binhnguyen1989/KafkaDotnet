using Confluent.SchemaRegistry;
using KafkaDotnet.Contracts;
using KafkaDotnet.Contracts.Events;
using KafkaDotnet.Domain.Orders.Repositories;
using KafkaDotnet.Infrastructure.Kafka.Consumer;
using KafkaDotnet.Infrastructure.Kafka.Topics;
using KafkaDotnet.Infrastructure.Persistence;
using KafkaDotnet.SharedKernel.Abstractions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace KafkaDotnet.OrderService.Features.Orders.Consumers;

/// <summary>
/// Saga step: PaymentCaptured → Order.Confirm()
///
/// When the payment service confirms funds have moved, the order transitions
/// to Confirmed and an OrderConfirmed integration event is written to the outbox.
/// Uses DB idempotency — order state change is not naturally idempotent.
/// </summary>
public sealed class PaymentCapturedConsumer(
    IServiceScopeFactory scopeFactory,
    IOptions<KafkaOptions> kafkaOptions,
    ISchemaRegistryClient schemaRegistry,
    PartitionMigrationState migrationState,
    ILogger<PaymentCapturedConsumer> logger
) : KafkaConsumerBase<PaymentCapturedIntegrationEvent>(
    scopeFactory, kafkaOptions, schemaRegistry, migrationState, logger)
{
    protected override string Topic           => KafkaTopics.PaymentCaptured;
    protected override string ConsumerGroupId => ConsumerGroups.OrderSaga;
    protected override bool UseDbIdempotency  => true;

    protected override async Task HandleAsync(
        IServiceProvider services,
        PaymentCapturedIntegrationEvent evt,
        CancellationToken ct)
    {
        var repo     = services.GetRequiredService<IOrderRepository>();
        var db       = services.GetRequiredService<AppDbContext>();
        var outbox   = services.GetRequiredService<IOutboxWriter>();
        var dataSource = services.GetRequiredService<Npgsql.NpgsqlDataSource>();

        await using var conn = await dataSource.OpenConnectionAsync(ct);
        await using var tx   = await conn.BeginTransactionAsync(ct);

        try
        {
            // Idempotency inside TX
            var inserted = await new Dapper.DynamicParameters() is var _ &&
                await conn.ExecuteScalarAsync<Guid?>(
                    """
                    INSERT INTO processed_messages (consumer_group, event_id, processed_at)
                    VALUES (@ConsumerGroup, @EventId, @Now)
                    ON CONFLICT (consumer_group, event_id) DO NOTHING
                    RETURNING event_id
                    """,
                    new { ConsumerGroup = ConsumerGroupId, evt.EventId, Now = DateTime.UtcNow },
                    transaction: tx);

            if (inserted is null) { await tx.RollbackAsync(ct); return; }

            var order = await repo.GetByIdForUpdateAsync(Guid.Parse(evt.OrderId), ct);
            if (order is null)
            {
                logger.LogWarning("Order {OrderId} not found for PaymentCaptured", evt.OrderId);
                await tx.RollbackAsync(ct);
                return;
            }

            order.Confirm();

            await conn.ExecuteAsync(
                """
                UPDATE orders SET status = @Status, updated_at = NOW(), version = version + 1
                WHERE id = @Id
                """,
                new { Status = order.Status.ToString(), Id = order.Id.Value },
                transaction: tx);

            await conn.ExecuteAsync(
                """
                INSERT INTO outbox_messages (id, aggregate_id, event_type, payload, occurred_on)
                VALUES (@Id, @AggregateId, @EventType, @Payload::jsonb, @OccurredOn)
                """,
                new
                {
                    Id          = Guid.NewGuid(),
                    AggregateId = order.Id.Value.ToString(),
                    EventType   = "orders.confirmed",
                    Payload     = System.Text.Json.JsonSerializer.Serialize(
                        new OrderConfirmedIntegrationEvent(
                            Guid.NewGuid(), order.Id.Value.ToString(), DateTime.UtcNow,
                            order.CustomerId, order.TotalAmount.Amount)),
                    OccurredOn  = DateTime.UtcNow
                },
                transaction: tx);

            await tx.CommitAsync(ct);

            logger.LogInformation(
                "Order {OrderId} confirmed after payment capture", evt.OrderId);
        }
        catch
        {
            await tx.RollbackAsync(ct);
            throw;
        }
    }
}
