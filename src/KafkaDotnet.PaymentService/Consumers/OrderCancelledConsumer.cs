using Confluent.SchemaRegistry;
using KafkaDotnet.Contracts;
using KafkaDotnet.Contracts.Events;
using KafkaDotnet.Infrastructure.Kafka.Consumer;
using KafkaDotnet.Infrastructure.Kafka.Topics;
using KafkaDotnet.PaymentService.Features.Payments.Commands;
using MediatR;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace KafkaDotnet.PaymentService.Consumers;

/// <summary>
/// Consumes orders.cancelled events.
/// If the order had a captured payment, initiates a refund.
/// If the payment was only authorised (not captured), calls void/release on the gateway.
/// If no payment exists, does nothing (order cancelled before payment).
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
    protected override string ConsumerGroupId => ConsumerGroups.PaymentService;
    protected override bool UseDbIdempotency  => true;

    protected override async Task HandleAsync(
        IServiceProvider services,
        OrderCancelledIntegrationEvent evt,
        CancellationToken ct)
    {
        var mediator = services.GetRequiredService<IMediator>();

        var result = await mediator.Send(new RefundPaymentCommand(
            EventId:  evt.EventId,
            OrderId:  evt.AggregateId,
            Reason:   evt.Reason
        ), ct);

        if (!result.IsSuccess)
            // Non-fatal — payment may not exist yet (cancelled before inventory reserved)
            logger.LogInformation(
                "Refund skipped for order {OrderId}: {Reason}", evt.AggregateId, result.Error);
        else
            logger.LogInformation("Refund initiated for cancelled order {OrderId}", evt.AggregateId);
    }
}
