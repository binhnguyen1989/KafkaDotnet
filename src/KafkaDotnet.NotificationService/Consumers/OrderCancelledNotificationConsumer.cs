using Confluent.SchemaRegistry;
using KafkaDotnet.Contracts;
using KafkaDotnet.Contracts.Events;
using KafkaDotnet.Infrastructure.Kafka.Consumer;
using KafkaDotnet.Infrastructure.Kafka.Topics;
using KafkaDotnet.NotificationService.Channels;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace KafkaDotnet.NotificationService.Consumers;

/// <summary>
/// Sends cancellation notice to the customer regardless of WHY the order was cancelled:
///   - Inventory unavailable (InventoryReservationFailed saga)
///   - Payment declined (PaymentFailed saga)
///   - Customer-initiated cancel (DELETE /api/orders/{id})
/// </summary>
public sealed class OrderCancelledNotificationConsumer(
    IServiceScopeFactory scopeFactory,
    IOptions<KafkaOptions> kafkaOptions,
    ISchemaRegistryClient schemaRegistry,
    PartitionMigrationState migrationState,
    ILogger<OrderCancelledNotificationConsumer> logger
) : KafkaConsumerBase<OrderCancelledIntegrationEvent>(
    scopeFactory, kafkaOptions, schemaRegistry, migrationState, logger)
{
    protected override string Topic             => KafkaTopics.OrdersCancelled;
    protected override string ConsumerGroupId   => ConsumerGroups.NotificationService;
    protected override bool   UseDbIdempotency  => false;
    protected override int    FetchMaxWaitMs    => 200;
    protected override int    MaxConcurrentMessages => 8;

    protected override async Task HandleAsync(
        IServiceProvider services,
        OrderCancelledIntegrationEvent evt,
        CancellationToken ct)
    {
        var channel = services.GetRequiredService<INotificationChannel>();

        await channel.SendAsync(new NotificationMessage(
            RecipientId:      evt.AggregateId,   // resolve to CustomerId in production
            Subject:          "Your order has been cancelled",
            Body:             $"Your order #{evt.AggregateId[..8]} has been cancelled. " +
                              $"Reason: {evt.Reason}. " +
                              $"If a payment was taken, a refund will be processed within 3-5 business days.",
            NotificationType: "order_cancelled",
            Metadata: new()
            {
                ["order_id"]    = evt.AggregateId,
                ["reason"]      = evt.Reason,
                ["occurred_on"] = evt.OccurredOn.ToString("O")
            }
        ), ct);

        logger.LogInformation(
            "Cancellation notification sent: orderId={OrderId} reason={Reason}",
            evt.AggregateId, evt.Reason);
    }
}
