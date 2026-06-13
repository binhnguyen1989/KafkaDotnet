using Confluent.SchemaRegistry;
using KafkaDotnet.Contracts;
using KafkaDotnet.Contracts.Events;
using KafkaDotnet.Infrastructure.Kafka.Consumer;
using KafkaDotnet.Infrastructure.Kafka.Topics;
using KafkaDotnet.OrderService.Features.Orders.Commands;
using MediatR;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace KafkaDotnet.OrderService.Features.Orders.Consumers;

/// <summary>
/// Saga compensation: PaymentFailed → Order.Cancel()
///
/// When the payment gateway declines the charge or capture fails, the order
/// must be cancelled so inventory is released and the customer is notified.
/// Uses Redis idempotency — CancelOrderHandler is idempotent (already-cancelled
/// orders return Failure but do not throw).
/// </summary>
public sealed class PaymentFailedConsumer(
    IServiceScopeFactory scopeFactory,
    IOptions<KafkaOptions> kafkaOptions,
    ISchemaRegistryClient schemaRegistry,
    PartitionMigrationState migrationState,
    ILogger<PaymentFailedConsumer> logger
) : KafkaConsumerBase<PaymentFailedIntegrationEvent>(
    scopeFactory, kafkaOptions, schemaRegistry, migrationState, logger)
{
    protected override string Topic           => KafkaTopics.PaymentFailed;
    protected override string ConsumerGroupId => ConsumerGroups.OrderSaga;
    protected override bool UseDbIdempotency  => false; // Redis sufficient — cancel is idempotent

    protected override async Task HandleAsync(
        IServiceProvider services,
        PaymentFailedIntegrationEvent evt,
        CancellationToken ct)
    {
        var mediator = services.GetRequiredService<IMediator>();

        var result = await mediator.Send(
            new CancelOrderCommand(
                Guid.Parse(evt.OrderId),
                $"Payment failed: [{evt.FailureCode}] {evt.Reason}"),
            ct);

        if (!result.IsSuccess)
            logger.LogWarning(
                "Could not cancel order {OrderId} after payment failure: {Error}",
                evt.OrderId, result.Error);
        else
            logger.LogInformation(
                "Order {OrderId} cancelled after payment failure [{Code}]",
                evt.OrderId, evt.FailureCode);
    }
}
