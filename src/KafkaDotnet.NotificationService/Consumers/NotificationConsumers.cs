using Confluent.SchemaRegistry;
using KafkaDotnet.Contracts;
using KafkaDotnet.Contracts.Events;
using KafkaDotnet.Infrastructure.Kafka.Consumer;
using KafkaDotnet.Infrastructure.Kafka.Topics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace KafkaDotnet.NotificationService.Consumers;

/// <summary>
/// Sends order confirmation notification when payment is captured.
/// Uses Redis idempotency — sending a duplicate email is low risk and
/// preferable to blocking the consumer group on a DB lock.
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
    protected override string Topic           => KafkaTopics.OrdersConfirmed;
    protected override string ConsumerGroupId => ConsumerGroups.NotificationService;
    protected override bool UseDbIdempotency  => false;

    protected override async Task HandleAsync(
        IServiceProvider services,
        OrderConfirmedIntegrationEvent evt,
        CancellationToken ct)
    {
        var notifier = services.GetRequiredService<INotificationSender>();

        await notifier.SendAsync(new NotificationRequest(
            To:       $"{evt.CustomerId}@example.com",  // real: look up from customer service
            Subject:  $"Order #{evt.AggregateId[..8].ToUpper()} Confirmed",
            Template: "order-confirmed",
            Data: new Dictionary<string, string>
            {
                ["orderId"]     = evt.AggregateId,
                ["customerId"]  = evt.CustomerId,
                ["totalAmount"] = evt.TotalAmount.ToString("F2"),
                ["occurredOn"]  = evt.OccurredOn.ToString("R")
            }
        ), ct);

        logger.LogInformation(
            "Order confirmed notification sent for order {OrderId} customer {CustomerId}",
            evt.AggregateId, evt.CustomerId);
    }
}

/// <summary>
/// Sends payment receipt when payment is captured.
/// Separate consumer from OrderConfirmed so billing and order notifications
/// can be scaled and monitored independently.
/// </summary>
public sealed class PaymentCapturedNotificationConsumer(
    IServiceScopeFactory scopeFactory,
    IOptions<KafkaOptions> kafkaOptions,
    ISchemaRegistryClient schemaRegistry,
    PartitionMigrationState migrationState,
    ILogger<PaymentCapturedNotificationConsumer> logger
) : KafkaConsumerBase<PaymentCapturedIntegrationEvent>(
    scopeFactory, kafkaOptions, schemaRegistry, migrationState, logger)
{
    protected override string Topic           => KafkaTopics.PaymentCaptured;
    protected override string ConsumerGroupId => ConsumerGroups.NotificationService;
    protected override bool UseDbIdempotency  => false;

    protected override async Task HandleAsync(
        IServiceProvider services,
        PaymentCapturedIntegrationEvent evt,
        CancellationToken ct)
    {
        var notifier = services.GetRequiredService<INotificationSender>();

        await notifier.SendAsync(new NotificationRequest(
            To:       $"billing@example.com",
            Subject:  $"Payment receipt — Order #{evt.OrderId[..8].ToUpper()}",
            Template: "payment-receipt",
            Data: new Dictionary<string, string>
            {
                ["orderId"]          = evt.OrderId,
                ["amount"]           = evt.Amount.ToString("F2"),
                ["currency"]         = evt.Currency,
                ["gatewayReference"] = evt.GatewayReference ?? "",
                ["occurredOn"]       = evt.OccurredOn.ToString("R")
            }
        ), ct);

        logger.LogInformation(
            "Payment receipt sent for order {OrderId} amount={Amount} {Currency}",
            evt.OrderId, evt.Amount, evt.Currency);
    }
}

/// <summary>Sends cancellation notification when an order is cancelled.</summary>
public sealed class OrderCancelledNotificationConsumer(
    IServiceScopeFactory scopeFactory,
    IOptions<KafkaOptions> kafkaOptions,
    ISchemaRegistryClient schemaRegistry,
    PartitionMigrationState migrationState,
    ILogger<OrderCancelledNotificationConsumer> logger
) : KafkaConsumerBase<OrderCancelledIntegrationEvent>(
    scopeFactory, kafkaOptions, schemaRegistry, migrationState, logger)
{
    protected override string Topic           => KafkaTopics.OrdersCancelled;
    protected override string ConsumerGroupId => ConsumerGroups.NotificationService;
    protected override bool UseDbIdempotency  => false;

    protected override async Task HandleAsync(
        IServiceProvider services,
        OrderCancelledIntegrationEvent evt,
        CancellationToken ct)
    {
        var notifier = services.GetRequiredService<INotificationSender>();

        await notifier.SendAsync(new NotificationRequest(
            To:       $"customer@example.com",
            Subject:  $"Order #{evt.AggregateId[..8].ToUpper()} Cancelled",
            Template: "order-cancelled",
            Data: new Dictionary<string, string>
            {
                ["orderId"] = evt.AggregateId,
                ["reason"]  = evt.Reason
            }
        ), ct);

        logger.LogInformation(
            "Cancellation notification sent for order {OrderId}", evt.AggregateId);
    }
}
