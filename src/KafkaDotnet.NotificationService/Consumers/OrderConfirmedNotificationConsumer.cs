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
/// ROOT CAUSE FIX — Cause 3: NotificationService was missing entirely.
/// Customers never received billing or order confirmation notifications.
///
/// Subscribes to orders.confirmed — sent when PaymentCaptured triggers Order.Confirm().
/// Sends the customer: "Your order has been confirmed and is being processed."
///
/// Uses Redis idempotency — sending a duplicate notification email is low risk
/// and the downstream send is naturally idempotent (duplicate email at worst).
/// FetchMaxWaitMs overridden to 200ms — notification latency target is < 2 seconds,
/// not sub-100ms like the payment saga steps.
/// </summary>
public sealed class OrderConfirmedNotificationConsumer(
    IServiceScopeFactory scopeFactory,
    IOptions<KafkaOptions> kafkaOptions,
    ISchemaRegistryClient schemaRegistry,
    PartitionMigrationState migrationState,
    ILogger<OrderConfirmedNotificationConsumer> logger
) : KafkaConsumerBase<OrderConfirmedIntegrationEvent>(
    scopeFactory, kafkaOptions, schemaRegistry, migrationState, logger)
{
    protected override string Topic             => KafkaTopics.OrdersConfirmed;
    protected override string ConsumerGroupId   => ConsumerGroups.NotificationService;
    protected override bool   UseDbIdempotency  => false;  // Redis sufficient
    protected override int    FetchMaxWaitMs    => 200;    // notification consumers tolerate slightly more latency
    protected override int    MaxConcurrentMessages => 8;  // notification I/O is fast

    protected override async Task HandleAsync(
        IServiceProvider services,
        OrderConfirmedIntegrationEvent evt,
        CancellationToken ct)
    {
        var channel = services.GetRequiredService<INotificationChannel>();

        await channel.SendAsync(new NotificationMessage(
            RecipientId:      evt.CustomerId,
            Subject:          "Your order has been confirmed",
            Body:             $"Great news! Your order (#{evt.AggregateId[..8]}) " +
                              $"for {evt.TotalAmount:C} has been confirmed and is being processed.",
            NotificationType: "order_confirmed",
            Metadata: new()
            {
                ["order_id"]     = evt.AggregateId,
                ["total_amount"] = evt.TotalAmount.ToString("F2"),
                ["occurred_on"]  = evt.OccurredOn.ToString("O")
            }
        ), ct);

        logger.LogInformation(
            "Order confirmation notification sent: orderId={OrderId} customer={CustomerId}",
            evt.AggregateId, evt.CustomerId);
    }
}
