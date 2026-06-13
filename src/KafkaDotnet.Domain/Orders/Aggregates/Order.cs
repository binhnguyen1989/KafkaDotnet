using KafkaDotnet.SharedKernel.Abstractions;
using KafkaDotnet.SharedKernel.Domain;
using KafkaDotnet.Contracts.Events;

namespace KafkaDotnet.Domain.Orders.Aggregates;

// ── Value Objects ─────────────────────────────────────────────────────────────

public sealed class OrderId : ValueObject
{
    public Guid Value { get; }
    public OrderId(Guid value) => Value = value == Guid.Empty
        ? throw new ArgumentException("OrderId cannot be empty")
        : value;

    public static OrderId New() => new(Guid.NewGuid());
    protected override IEnumerable<object?> GetEqualityComponents() { yield return Value; }
    public override string ToString() => Value.ToString();
}

public sealed class Money : ValueObject
{
    public decimal Amount { get; }
    public string Currency { get; }

    public Money(decimal amount, string currency)
    {
        if (amount < 0) throw new ArgumentException("Amount cannot be negative");
        Amount = amount;
        Currency = currency ?? throw new ArgumentNullException(nameof(currency));
    }

    public static Money operator +(Money a, Money b)
    {
        if (a.Currency != b.Currency) throw new InvalidOperationException("Currency mismatch");
        return new Money(a.Amount + b.Amount, a.Currency);
    }

    protected override IEnumerable<object?> GetEqualityComponents()
    {
        yield return Amount;
        yield return Currency;
    }
}

// ── Order line item ───────────────────────────────────────────────────────────

public sealed class LineItem : Entity<Guid>
{
    public string ProductId { get; private set; } = default!;
    public string ProductName { get; private set; } = default!;
    public int Quantity { get; private set; }
    public Money UnitPrice { get; private set; } = default!;
    public Money TotalPrice => new(UnitPrice.Amount * Quantity, UnitPrice.Currency);

    private LineItem() { }

    public static LineItem Create(string productId, string productName, int quantity, Money unitPrice)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(productId);
        if (quantity <= 0) throw new ArgumentException("Quantity must be positive");

        return new LineItem
        {
            Id = Guid.NewGuid(),
            ProductId = productId,
            ProductName = productName,
            Quantity = quantity,
            UnitPrice = unitPrice
        };
    }
}

// ── Order status ──────────────────────────────────────────────────────────────

public enum OrderStatus
{
    Pending,
    InventoryReserved,
    Confirmed,
    Cancelled
}

// ── Order aggregate ───────────────────────────────────────────────────────────

public sealed class Order : AggregateRoot<OrderId>
{
    private readonly List<LineItem> _lineItems = [];

    public string CustomerId { get; private set; } = default!;
    public OrderStatus Status { get; private set; }
    public IReadOnlyList<LineItem> LineItems => _lineItems.AsReadOnly();
    public Money TotalAmount => _lineItems
        .Aggregate(new Money(0, "USD"), (acc, item) => acc + item.TotalPrice);
    public DateTime CreatedAt { get; private set; }
    public DateTime? UpdatedAt { get; private set; }

    // EF Core requires parameterless ctor
    private Order() { }

    // ── Factory ───────────────────────────────────────────────────────────────

    public static Order Create(string customerId, List<(string productId, string name, int qty, Money price)> items)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(customerId);
        if (items is null || items.Count == 0) throw new ArgumentException("Order must have at least one item");

        var order = new Order
        {
            Id = OrderId.New(),
            CustomerId = customerId,
            Status = OrderStatus.Pending,
            CreatedAt = DateTime.UtcNow
        };

        foreach (var (productId, name, qty, price) in items)
            order._lineItems.Add(LineItem.Create(productId, name, qty, price));

        order.RaiseDomainEvent(new OrderCreatedDomainEvent(
            Guid.NewGuid(),
            DateTime.UtcNow,
            order.Id.Value,
            order.CustomerId,
            order.TotalAmount.Amount,
            order.LineItems.Select(l => new OrderLineItemDto(l.ProductId, l.ProductName, l.Quantity, l.UnitPrice.Amount)).ToList()
        ));

        return order;
    }

    // ── Behaviour ─────────────────────────────────────────────────────────────

    public void MarkInventoryReserved()
    {
        if (Status != OrderStatus.Pending)
            throw new InvalidOperationException($"Cannot reserve inventory for order in status {Status}");

        Status = OrderStatus.InventoryReserved;
        UpdatedAt = DateTime.UtcNow;
        RaiseDomainEvent(new OrderInventoryReservedDomainEvent(Guid.NewGuid(), DateTime.UtcNow, Id.Value));
    }

    public void Confirm()
    {
        if (Status != OrderStatus.InventoryReserved)
            throw new InvalidOperationException(
                $"Cannot confirm order in status {Status}. Must be InventoryReserved.");

        Status    = OrderStatus.Confirmed;
        UpdatedAt = DateTime.UtcNow;
        RaiseDomainEvent(new OrderConfirmedDomainEvent(Guid.NewGuid(), DateTime.UtcNow, Id.Value));
    }

    public void Cancel(string reason)
    {
        if (Status == OrderStatus.Cancelled)
            throw new InvalidOperationException("Order already cancelled");

        Status = OrderStatus.Cancelled;
        UpdatedAt = DateTime.UtcNow;
        RaiseDomainEvent(new OrderCancelledDomainEvent(Guid.NewGuid(), DateTime.UtcNow, Id.Value, reason));
    }
}

// ── Domain events ─────────────────────────────────────────────────────────────

public sealed record OrderCreatedDomainEvent(
    Guid EventId,
    DateTime OccurredOn,
    Guid OrderId,
    string CustomerId,
    decimal TotalAmount,
    List<OrderLineItemDto> LineItems
) : IDomainEvent;

public sealed record OrderInventoryReservedDomainEvent(
    Guid EventId,
    DateTime OccurredOn,
    Guid OrderId
) : IDomainEvent;

public sealed record OrderConfirmedDomainEvent(
    Guid EventId,
    DateTime OccurredOn,
    Guid OrderId
) : IDomainEvent;

public sealed record OrderCancelledDomainEvent(
    Guid EventId,
    DateTime OccurredOn,
    Guid OrderId,
    string Reason
) : IDomainEvent;
