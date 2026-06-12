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

// ── DTOs ──────────────────────────────────────────────────────────────────────

public sealed record OrderLineItemDto(string ProductId, string ProductName, int Quantity, decimal UnitPrice);
public sealed record ReservedItemDto(string ProductId, int Quantity);
