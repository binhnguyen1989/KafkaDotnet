using Confluent.SchemaRegistry;
using KafkaDotnet.Contracts;
using KafkaDotnet.Contracts.Events;
using KafkaDotnet.Infrastructure.Kafka.Consumer;
using KafkaDotnet.Infrastructure.Kafka.Topics;
using KafkaDotnet.PaymentService.Features.Payments.Commands;
using KafkaDotnet.PaymentService.Features.Payments.Queries;
using MediatR;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace KafkaDotnet.PaymentService.Consumers;

/// <summary>
/// Saga step: InventoryReserved → ProcessPayment
///
/// Flow:
///   1. Lookup order (amount + customer) via GetOrderForPaymentQuery
///   2. Resolve saved payment method for the customer
///   3. Dispatch ProcessPaymentCommand (handles DB idempotency + gateway calls)
///
/// Uses DB-level idempotency — payment is a financial operation.
/// The ProcessPaymentHandler manages its own transaction, so UseDbIdempotency=true
/// here means the base class skips the Redis pre-check.
/// </summary>
public sealed class InventoryReservedConsumer(
    IServiceScopeFactory scopeFactory,
    IOptions<KafkaOptions> kafkaOptions,
    ISchemaRegistryClient schemaRegistry,
    PartitionMigrationState migrationState,
    ILogger<InventoryReservedConsumer> logger
) : KafkaConsumerBase<InventoryReservedIntegrationEvent>(
    scopeFactory, kafkaOptions, schemaRegistry, migrationState, logger)
{
    protected override string Topic           => KafkaTopics.InventoryReserved;
    protected override string ConsumerGroupId => ConsumerGroups.PaymentService;
    protected override bool UseDbIdempotency  => true;

    protected override async Task HandleAsync(
        IServiceProvider services,
        InventoryReservedIntegrationEvent evt,
        CancellationToken ct)
    {
        var mediator = services.GetRequiredService<IMediator>();

        // ── 1. Look up the order to get amount and customer ───────────────────
        var orderResult = await mediator.Send(new GetOrderForPaymentQuery(evt.OrderId), ct);
        if (!orderResult.IsSuccess)
            throw new InvalidOperationException(
                $"Cannot process payment — order lookup failed: {orderResult.Error}");

        var order = orderResult.Value!;

        // ── 2. Resolve saved payment method ───────────────────────────────────
        // In production: call customer-service / vault API with order.CustomerId
        // to retrieve the tokenised card. Never pass raw card data through Kafka.
        var paymentMethod = await ResolvePaymentMethodAsync(order.CustomerId, ct);

        // ── 3. Process payment ────────────────────────────────────────────────
        var result = await mediator.Send(new ProcessPaymentCommand(
            EventId:    evt.EventId,
            OrderId:    evt.OrderId,
            CustomerId: order.CustomerId,
            Amount:     order.TotalAmount,
            Currency:   order.Currency,
            Method:     paymentMethod
        ), ct);

        if (!result.IsSuccess)
            throw new InvalidOperationException(
                $"Payment processing failed for order {evt.OrderId}: {result.Error}");

        logger.LogInformation(
            "Payment {PaymentId} processed for order {OrderId} — status={Status}",
            result.Value!.PaymentId, evt.OrderId, result.Value.Status);
    }

    /// <summary>
    /// Resolves the customer's saved payment method token from the vault.
    /// In production: inject IVaultClient and call vault.GetDefaultMethodAsync(customerId).
    /// The token is opaque — never log it, never store it unencrypted.
    /// </summary>
    private static Task<PaymentMethodDto> ResolvePaymentMethodAsync(
        string customerId, CancellationToken ct) =>
        Task.FromResult(new PaymentMethodDto(
            Type:        "card",
            Last4:       "4242",
            ExpiryMonth: "12",
            ExpiryYear:  "2027",
            Token:       $"tok_test_{customerId}"   // stub: real impl calls vault API
        ));
}
