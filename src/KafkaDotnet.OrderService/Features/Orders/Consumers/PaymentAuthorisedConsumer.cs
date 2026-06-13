using Confluent.SchemaRegistry;
using KafkaDotnet.Contracts;
using KafkaDotnet.Contracts.Events;
using KafkaDotnet.Infrastructure.Kafka.Consumer;
using KafkaDotnet.Infrastructure.Kafka.Topics;
using MediatR;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Dapper;
using KafkaDotnet.SharedKernel.Abstractions;
using Npgsql;
using System.Text.Json;

namespace KafkaDotnet.OrderService.Features.Orders.Consumers;

/// <summary>
/// Saga step: payment.authorised → confirm order (status = Confirmed) → outbox
/// Uses Redis idempotency — updating order status to Confirmed is idempotent.
/// </summary>
public sealed class PaymentAuthorisedConsumer(
    IServiceScopeFactory scopeFactory,
    IOptions<KafkaOptions> kafkaOptions,
    ISchemaRegistryClient schemaRegistry,
    PartitionMigrationState migrationState,
    ILogger<PaymentAuthorisedConsumer> logger
) : KafkaConsumerBase<PaymentAuthorisedIntegrationEvent>(
    scopeFactory, kafkaOptions, schemaRegistry, migrationState, logger)
{
    protected override string Topic           => KafkaTopics.PaymentAuthorised;
    protected override string ConsumerGroupId => ConsumerGroups.OrderSaga;
    protected override bool UseDbIdempotency  => false; // status update is idempotent

    protected override async Task HandleAsync(
        IServiceProvider services,
        PaymentAuthorisedIntegrationEvent evt,
        CancellationToken ct)
    {
        var dataSource = services.GetRequiredService<NpgsqlDataSource>();
        await using var conn = await dataSource.OpenConnectionAsync(ct);

        var updated = await conn.ExecuteAsync(
            """
            UPDATE orders
            SET status     = 'Confirmed',
                updated_at = NOW(),
                version    = version + 1
            WHERE id = @OrderId
              AND status NOT IN ('Cancelled', 'Confirmed')
            """,
            new { OrderId = Guid.Parse(evt.OrderId) });

        if (updated > 0)
            logger.LogInformation("Order {OrderId} confirmed after payment authorised", evt.OrderId);
        else
            logger.LogDebug("Order {OrderId} already confirmed or cancelled — skipping", evt.OrderId);
    }
}
