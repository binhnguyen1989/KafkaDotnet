using KafkaDotnet.SharedKernel.Abstractions;
using KafkaDotnet.SharedKernel.Domain;

namespace KafkaDotnet.Domain.Payments.Aggregates;

// ── Value Objects ─────────────────────────────────────────────────────────────

public sealed class PaymentId : ValueObject
{
    public Guid Value { get; }
    public PaymentId(Guid value) => Value = value == Guid.Empty
        ? throw new ArgumentException("PaymentId cannot be empty") : value;
    public static PaymentId New() => new(Guid.NewGuid());
    protected override IEnumerable<object?> GetEqualityComponents() { yield return Value; }
    public override string ToString() => Value.ToString();
}

public sealed class PaymentMethod : ValueObject
{
    public string Type        { get; }   // "card", "bank_transfer"
    public string Last4       { get; }
    public string ExpiryMonth { get; }
    public string ExpiryYear  { get; }
    public string Token       { get; }   // gateway tokenised card reference — NEVER store raw PAN

    public PaymentMethod(string type, string last4, string expiryMonth, string expiryYear, string token)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(type);
        ArgumentException.ThrowIfNullOrWhiteSpace(token);
        Type        = type;
        Last4       = last4;
        ExpiryMonth = expiryMonth;
        ExpiryYear  = expiryYear;
        Token       = token;
    }

    protected override IEnumerable<object?> GetEqualityComponents()
    {
        yield return Type; yield return Last4; yield return ExpiryMonth;
        yield return ExpiryYear; yield return Token;
    }
}

// ── Payment status ─────────────────────────────────────────────────────────────

public enum PaymentStatus
{
    Pending,       // created, waiting for gateway
    Authorised,    // gateway approved — funds on hold
    Captured,      // funds moved to merchant account
    Failed,        // gateway declined or error
    RefundRequested,
    Refunded
}

// ── Payment aggregate ──────────────────────────────────────────────────────────

public sealed class Payment : AggregateRoot<PaymentId>
{
    public string        OrderId          { get; private set; } = default!;
    public string        CustomerId       { get; private set; } = default!;
    public decimal       Amount           { get; private set; }
    public string        Currency         { get; private set; } = default!;
    public PaymentMethod Method           { get; private set; } = default!;
    public PaymentStatus Status           { get; private set; }
    public string?       GatewayReference { get; private set; }
    public string?       FailureReason    { get; private set; }
    public string?       FailureCode      { get; private set; }
    public int           AttemptCount     { get; private set; }
    public DateTime      CreatedAt        { get; private set; }
    public DateTime?     UpdatedAt        { get; private set; }

    private Payment() { }

    // ── Factory ────────────────────────────────────────────────────────────────

    public static Payment Create(
        string orderId, string customerId,
        decimal amount, string currency,
        PaymentMethod method)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(orderId);
        ArgumentException.ThrowIfNullOrWhiteSpace(customerId);
        if (amount <= 0)   throw new ArgumentException("Amount must be positive");
        if (currency?.Length != 3) throw new ArgumentException("Currency must be 3-char ISO code");

        var payment = new Payment
        {
            Id         = PaymentId.New(),
            OrderId    = orderId,
            CustomerId = customerId,
            Amount     = amount,
            Currency   = currency!,
            Method     = method,
            Status     = PaymentStatus.Pending,
            CreatedAt  = DateTime.UtcNow
        };

        payment.RaiseDomainEvent(new PaymentCreatedDomainEvent(
            Guid.NewGuid(), DateTime.UtcNow,
            payment.Id.Value, orderId, customerId, amount, currency!));

        return payment;
    }

    // ── Behaviours ─────────────────────────────────────────────────────────────

    public void Authorise(string gatewayReference)
    {
        EnsureStatus(PaymentStatus.Pending, "authorise");
        ArgumentException.ThrowIfNullOrWhiteSpace(gatewayReference);

        Status           = PaymentStatus.Authorised;
        GatewayReference = gatewayReference;
        UpdatedAt        = DateTime.UtcNow;

        RaiseDomainEvent(new PaymentAuthorisedDomainEvent(
            Guid.NewGuid(), DateTime.UtcNow, Id.Value, OrderId, Amount, Currency, gatewayReference));
    }

    public void Capture()
    {
        EnsureStatus(PaymentStatus.Authorised, "capture");

        Status    = PaymentStatus.Captured;
        UpdatedAt = DateTime.UtcNow;

        RaiseDomainEvent(new PaymentCapturedDomainEvent(
            Guid.NewGuid(), DateTime.UtcNow, Id.Value, OrderId, Amount, Currency, GatewayReference!));
    }

    public void Fail(string reason, string failureCode)
    {
        if (Status is PaymentStatus.Captured or PaymentStatus.Refunded)
            throw new InvalidOperationException($"Cannot fail payment in status {Status}");

        AttemptCount++;
        Status        = PaymentStatus.Failed;
        FailureReason = reason;
        FailureCode   = failureCode;
        UpdatedAt     = DateTime.UtcNow;

        RaiseDomainEvent(new PaymentFailedDomainEvent(
            Guid.NewGuid(), DateTime.UtcNow, Id.Value, OrderId, reason, failureCode));
    }

    public void RequestRefund(string reason)
    {
        if (Status != PaymentStatus.Captured)
            throw new InvalidOperationException(
                $"Can only refund captured payments. Current status: {Status}");

        Status    = PaymentStatus.RefundRequested;
        UpdatedAt = DateTime.UtcNow;

        RaiseDomainEvent(new PaymentRefundRequestedDomainEvent(
            Guid.NewGuid(), DateTime.UtcNow, Id.Value, OrderId, Amount, Currency, reason));
    }

    public void ConfirmRefund(string gatewayReference)
    {
        EnsureStatus(PaymentStatus.RefundRequested, "confirm refund");

        Status           = PaymentStatus.Refunded;
        GatewayReference = gatewayReference;
        UpdatedAt        = DateTime.UtcNow;

        RaiseDomainEvent(new PaymentRefundedDomainEvent(
            Guid.NewGuid(), DateTime.UtcNow, Id.Value, OrderId, Amount, Currency, gatewayReference));
    }

    private void EnsureStatus(PaymentStatus expected, string operation)
    {
        if (Status != expected)
            throw new InvalidOperationException(
                $"Cannot {operation} payment. Expected status {expected}, got {Status}");
    }
}

// ── Domain events ──────────────────────────────────────────────────────────────

public sealed record PaymentCreatedDomainEvent(
    Guid EventId, DateTime OccurredOn,
    Guid PaymentId, string OrderId, string CustomerId, decimal Amount, string Currency
) : IDomainEvent;

public sealed record PaymentAuthorisedDomainEvent(
    Guid EventId, DateTime OccurredOn,
    Guid PaymentId, string OrderId, decimal Amount, string Currency, string GatewayReference
) : IDomainEvent;

public sealed record PaymentCapturedDomainEvent(
    Guid EventId, DateTime OccurredOn,
    Guid PaymentId, string OrderId, decimal Amount, string Currency, string GatewayReference
) : IDomainEvent;

public sealed record PaymentFailedDomainEvent(
    Guid EventId, DateTime OccurredOn,
    Guid PaymentId, string OrderId, string Reason, string FailureCode
) : IDomainEvent;

public sealed record PaymentRefundRequestedDomainEvent(
    Guid EventId, DateTime OccurredOn,
    Guid PaymentId, string OrderId, decimal Amount, string Currency, string Reason
) : IDomainEvent;

public sealed record PaymentRefundedDomainEvent(
    Guid EventId, DateTime OccurredOn,
    Guid PaymentId, string OrderId, decimal Amount, string Currency, string GatewayReference
) : IDomainEvent;
