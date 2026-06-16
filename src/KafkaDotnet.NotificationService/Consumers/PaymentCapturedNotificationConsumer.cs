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
/// Billing notification — sent when funds are successfully captured.
/// "Your payment of $X has been processed."
/// This is the primary customer-facing billing notification.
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
    protected override string Topic             => KafkaTopics.PaymentCaptured;
    protected override string ConsumerGroupId   => ConsumerGroups.NotificationService;
    protected override bool   UseDbIdempotency  => false;
    protected override int    FetchMaxWaitMs    => 200;
    protected override int    MaxConcurrentMessages => 8;

    protected override async Task HandleAsync(
        IServiceProvider services,
        PaymentCapturedIntegrationEvent evt,
        CancellationToken ct)
    {
        var channel = services.GetRequiredService<INotificationChannel>();

        await channel.SendAsync(new NotificationMessage(
            RecipientId:      evt.AggregateId,          // PaymentId — resolve to CustomerId in real impl
            Subject:          $"Payment of {evt.Amount:C} {evt.Currency} processed",
            Body:             $"Your payment of {evt.Amount:C} {evt.Currency} for order " +
                              $"#{evt.OrderId[..8]} has been successfully processed. " +
                              $"Reference: {evt.GatewayReference}",
            NotificationType: "payment_captured",
            Metadata: new()
            {
                ["order_id"]          = evt.OrderId,
                ["amount"]            = evt.Amount.ToString("F2"),
                ["currency"]          = evt.Currency,
                ["gateway_reference"] = evt.GatewayReference,
                ["occurred_on"]       = evt.OccurredOn.ToString("O")
            }
        ), ct);

        logger.LogInformation(
            "Billing notification sent: orderId={OrderId} amount={Amount} {Currency}",
            evt.OrderId, evt.Amount, evt.Currency);
    }
}
