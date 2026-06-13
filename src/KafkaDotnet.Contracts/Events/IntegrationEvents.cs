using KafkaDotnet.SharedKernel.Abstractions;

namespace KafkaDotnet.Contracts.Events;

// ── Orders ────────────────────────────────────────────────────────────────────

public sealed record OrderCreatedIntegrationEvent(
    Guid EventId,
    string AggregateId,
    DateTime OccurredOn,
    string CustomerId,
    string Status,
    decimal TotalAmount,
    List<OrderLineItemDto> LineItems
) : IIntegrationEvent
{
    public string EventType => "orders.created";
}

public sealed record OrderCancelledIntegrationEvent(
    Guid EventId,
    string AggregateId,
    DateTime OccurredOn,
    string Reason
) : IIntegrationEvent
{
    public string EventType => "orders.cancelled";
}

public sealed record OrderConfirmedIntegrationEvent(
    Guid EventId,
    string AggregateId,
    DateTime OccurredOn,
    string CustomerId,
    decimal TotalAmount
) : IIntegrationEvent
{
    public string EventType => "orders.confirmed";
}

// ── Inventory ─────────────────────────────────────────────────────────────────

public sealed record InventoryReservedIntegrationEvent(
    Guid EventId,
    string AggregateId,
    DateTime OccurredOn,
    string OrderId,
    List<ReservedItemDto> ReservedItems
) : IIntegrationEvent
{
    public string EventType => "inventory.reserved";
}

public sealed record InventoryReservationFailedIntegrationEvent(
    Guid EventId,
    string AggregateId,
    DateTime OccurredOn,
    string OrderId,
    string Reason
) : IIntegrationEvent
{
    public string EventType => "inventory.reservation-failed";
}

// ── Payment ───────────────────────────────────────────────────────────────────

/// <summary>Published by OrderService saga when inventory is reserved and payment should be charged.</summary>
public sealed record PaymentRequestedIntegrationEvent(
    Guid EventId,
    string AggregateId,       // PaymentId
    DateTime OccurredOn,
    string OrderId,
    string CustomerId,
    decimal Amount,
    string Currency,
    PaymentMethodDto PaymentMethod
) : IIntegrationEvent
{
    public string EventType => "payment.requested";
}

/// <summary>Published by PaymentService when the payment gateway authorises the charge.</summary>
public sealed record PaymentAuthorisedIntegrationEvent(
    Guid EventId,
    string AggregateId,       // PaymentId
    DateTime OccurredOn,
    string OrderId,
    decimal Amount,
    string Currency,
    string GatewayReference   // external gateway transaction ID
) : IIntegrationEvent
{
    public string EventType => "payment.authorised";
}

/// <summary>Published by PaymentService after capture completes (funds moved).</summary>
public sealed record PaymentCapturedIntegrationEvent(
    Guid EventId,
    string AggregateId,
    DateTime OccurredOn,
    string OrderId,
    decimal Amount,
    string Currency,
    string GatewayReference
) : IIntegrationEvent
{
    public string EventType => "payment.captured";
}

/// <summary>Published by PaymentService when the gateway declines or an error occurs.</summary>
public sealed record PaymentFailedIntegrationEvent(
    Guid EventId,
    string AggregateId,
    DateTime OccurredOn,
    string OrderId,
    string Reason,
    string FailureCode        // gateway-specific error code
) : IIntegrationEvent
{
    public string EventType => "payment.failed";
}

/// <summary>Published by OrderService when a cancellation triggers a refund of a captured payment.</summary>
public sealed record PaymentRefundRequestedIntegrationEvent(
    Guid EventId,
    string AggregateId,
    DateTime OccurredOn,
    string OrderId,
    string OriginalPaymentId,
    decimal RefundAmount,
    string Currency,
    string Reason
) : IIntegrationEvent
{
    public string EventType => "payment.refund-requested";
}

/// <summary>Published by PaymentService when the refund is confirmed by the gateway.</summary>
public sealed record PaymentRefundedIntegrationEvent(
    Guid EventId,
    string AggregateId,
    DateTime OccurredOn,
    string OrderId,
    decimal RefundAmount,
    string Currency,
    string GatewayReference
) : IIntegrationEvent
{
    public string EventType => "payment.refunded";
}

// ── DTOs ──────────────────────────────────────────────────────────────────────

public sealed record OrderLineItemDto(string ProductId, string ProductName, int Quantity, decimal UnitPrice);
public sealed record ReservedItemDto(string ProductId, int Quantity);
public sealed record PaymentMethodDto(string Type, string Last4, string ExpiryMonth, string ExpiryYear, string Token);
