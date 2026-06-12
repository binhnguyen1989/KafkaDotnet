using Confluent.SchemaRegistry;
using KafkaDotnet.Infrastructure.Kafka.Topics;
using KafkaDotnet.Contracts;
using KafkaDotnet.Contracts.Events;
using KafkaDotnet.Infrastructure.Kafka.Consumer;
using KafkaDotnet.OrderService.Features.Orders.Commands;
using MediatR;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace KafkaDotnet.OrderService.Features.Orders.Consumers;

/// <summary>
/// Saga compensation consumer.
/// When inventory reservation fails, automatically cancels the order.
/// Uses Redis idempotency — CancelOrder is idempotent (already-cancelled orders
/// return Result.Failure but do NOT throw, so duplicates are safe).
/// </summary>
public sealed class InventoryReservationFailedConsumer(
    IServiceScopeFactory scopeFactory,
    IOptions<KafkaOptions> kafkaOptions,
    ISchemaRegistryClient schemaRegistry,
    PartitionMigrationState migrationState,
    ILogger<InventoryReservationFailedConsumer> logger
) : KafkaConsumerBase<InventoryReservationFailedIntegrationEvent>(scopeFactory, kafkaOptions, schemaRegistry, migrationState, logger)
{
    protected override string Topic           => KafkaTopics.InventoryReservationFailed;
    protected override string ConsumerGroupId => ConsumerGroups.OrderSaga;
    protected override bool UseDbIdempotency  => false; // Redis sufficient — cancel is idempotent

    protected override async Task HandleAsync(
        IServiceProvider services,
        InventoryReservationFailedIntegrationEvent evt,
        CancellationToken ct)
    {
        var mediator = services.GetRequiredService<IMediator>();

        var result = await mediator.Send(
            new CancelOrderCommand(
                Guid.Parse(evt.AggregateId),
                $"Inventory reservation failed: {evt.Reason}"),
            ct);

        if (!result.IsSuccess)
            logger.LogWarning(
                "Could not cancel order {OrderId}: {Error}. May already be cancelled.",
                evt.AggregateId, result.Error);
        else
            logger.LogInformation(
                "Order {OrderId} auto-cancelled due to inventory failure", evt.AggregateId);
    }
}
