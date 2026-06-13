using KafkaDotnet.Domain.Payments.Aggregates;

namespace KafkaDotnet.Infrastructure.Payment;

// ── Gateway abstraction ────────────────────────────────────────────────────────

/// <summary>
/// Abstraction over the external payment gateway (Stripe, Braintree, etc.).
/// All calls are idempotency-key aware — passing PaymentId ensures the gateway
/// deduplicates retried requests on its side.
/// </summary>
public interface IPaymentGateway
{
    /// <summary>
    /// Authorise a charge (puts funds on hold without moving them).
    /// Returns the gateway's transaction reference.
    /// </summary>
    Task<GatewayResult> AuthoriseAsync(
        Guid idempotencyKey,
        string orderId,
        decimal amount,
        string currency,
        PaymentMethod method,
        CancellationToken ct = default);

    /// <summary>
    /// Capture a previously authorised transaction (moves funds).
    /// </summary>
    Task<GatewayResult> CaptureAsync(
        Guid idempotencyKey,
        string gatewayReference,
        decimal amount,
        CancellationToken ct = default);

    /// <summary>
    /// Refund a captured transaction.
    /// </summary>
    Task<GatewayResult> RefundAsync(
        Guid idempotencyKey,
        string gatewayReference,
        decimal amount,
        string currency,
        CancellationToken ct = default);
}

public sealed record GatewayResult(
    bool    IsSuccess,
    string? GatewayReference,
    string? FailureReason,
    string? FailureCode
)
{
    public static GatewayResult Success(string reference) =>
        new(true, reference, null, null);

    public static GatewayResult Failure(string reason, string code = "GENERIC_ERROR") =>
        new(false, null, reason, code);
}

// ── Stub implementation ────────────────────────────────────────────────────────
// Replace with real Stripe/Braintree SDK call in production.
// This stub authorises all cards ending in "0000" as declined, rest as approved.

public sealed class StubPaymentGateway : IPaymentGateway
{
    public Task<GatewayResult> AuthoriseAsync(
        Guid idempotencyKey, string orderId, decimal amount,
        string currency, PaymentMethod method, CancellationToken ct = default)
    {
        // Simulate decline for test card last4 = "0000"
        if (method.Last4 == "0000")
            return Task.FromResult(GatewayResult.Failure("Card declined", "CARD_DECLINED"));

        var reference = $"AUTH_{idempotencyKey:N}";
        return Task.FromResult(GatewayResult.Success(reference));
    }

    public Task<GatewayResult> CaptureAsync(
        Guid idempotencyKey, string gatewayReference,
        decimal amount, CancellationToken ct = default)
    {
        var reference = $"CAPT_{gatewayReference}";
        return Task.FromResult(GatewayResult.Success(reference));
    }

    public Task<GatewayResult> RefundAsync(
        Guid idempotencyKey, string gatewayReference,
        decimal amount, string currency, CancellationToken ct = default)
    {
        var reference = $"REFUND_{gatewayReference}";
        return Task.FromResult(GatewayResult.Success(reference));
    }
}
