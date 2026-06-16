using Dapper;
using KafkaDotnet.Contracts.Events;
using KafkaDotnet.Domain.Payments.Aggregates;
using KafkaDotnet.Domain.Payments.Repositories;
using KafkaDotnet.Infrastructure.Payment;
using KafkaDotnet.SharedKernel.Abstractions;
using MediatR;
using Npgsql;
using System.Text.Json;

namespace KafkaDotnet.PaymentService.Features.Payments.Commands;

// ── Command ───────────────────────────────────────────────────────────────────

public sealed record ProcessPaymentCommand(
    Guid   EventId,     // idempotency key = triggering InventoryReserved event ID
    string OrderId,
    string CustomerId,
    decimal Amount,
    string Currency,
    PaymentMethodDto Method
) : IRequest<Result<ProcessPaymentResponse>>;

public sealed record ProcessPaymentResponse(
    Guid   PaymentId,
    string Status,
    string? GatewayReference
);

// ── Handler ───────────────────────────────────────────────────────────────────

/// <summary>
/// Processes a payment: Authorise → Capture.
///
/// ── Critical ordering: DB record BEFORE gateway call ────────────────────────
/// The payment row is inserted with status=Pending BEFORE calling the gateway.
/// This means if the gateway call succeeds but the process crashes before
/// updating the DB, we have a record we can reconcile — we know a charge
/// was attempted for this order and can check the gateway's status.
///
/// Without this: gateway charge succeeds, pod crashes, row never written,
/// customer charged with no record. Unrecoverable.
///
/// ── Idempotency ──────────────────────────────────────────────────────────────
/// Uses DB-level idempotency (processed_messages INSERT ON CONFLICT).
/// The payment row INSERT uses ON CONFLICT DO NOTHING on (order_id) as a
/// secondary guard — two concurrent consumers cannot create two payments
/// for the same order.
///
/// ── Gateway idempotency ───────────────────────────────────────────────────────
/// PaymentId is passed as the gateway idempotency key for Authorise and Capture.
/// If the gateway receives the same key twice, it returns the original result
/// rather than charging twice. This is standard Stripe/Braintree behaviour.
///
/// ── Authorise vs Capture ─────────────────────────────────────────────────────
/// Authorise:  puts funds on hold at the gateway instantly.
/// Capture:    moves the held funds to the merchant — done separately.
/// Separating them allows cancellation between the two steps without charging.
///
/// ── Outbox ───────────────────────────────────────────────────────────────────
/// PaymentAuthorised OR PaymentFailed is written to outbox_messages in the
/// same TX as the payment row insert. PaymentCaptured is written after
/// capture in a separate TX. Both are relayed by OutboxRelayService.
/// </summary>
public sealed class ProcessPaymentHandler(
    IPaymentRepository paymentRepository,
    IPaymentGateway gateway,
    NpgsqlDataSource dataSource
) : IRequestHandler<ProcessPaymentCommand, Result<ProcessPaymentResponse>>
{
    public async Task<Result<ProcessPaymentResponse>> Handle(
        ProcessPaymentCommand request,
        CancellationToken ct)
    {
        await using var conn = await dataSource.OpenConnectionAsync(ct);
        await using var tx   = await conn.BeginTransactionAsync(ct);

        try
        {
            // ── 1. Idempotency check ──────────────────────────────────────────
            var inserted = await conn.ExecuteScalarAsync<Guid?>(
                """
                INSERT INTO processed_messages (consumer_group, event_id, processed_at)
                VALUES (@ConsumerGroup, @EventId, @ProcessedAt)
                ON CONFLICT (consumer_group, event_id) DO NOTHING
                RETURNING event_id
                """,
                new { ConsumerGroup = ConsumerGroups.PaymentService, request.EventId, ProcessedAt = DateTime.UtcNow },
                transaction: tx);

            if (inserted is null)
            {
                // Duplicate event — return existing payment state
                await tx.RollbackAsync(ct);
                var existing = await paymentRepository.GetByOrderIdAsync(request.OrderId, ct);
                return existing is null
                    ? Result<ProcessPaymentResponse>.Failure("Duplicate event but no payment found")
                    : Result<ProcessPaymentResponse>.Success(new ProcessPaymentResponse(
                        existing.Id.Value, existing.Status.ToString(), existing.GatewayReference));
            }

            // ── 2. Guard: one payment per order ───────────────────────────────
            // Double-check even after idempotency — protects against two different
            // triggering events both passing the idempotency check
            var existingPayment = await conn.QuerySingleOrDefaultAsync<Guid?>(
                "SELECT id FROM payments WHERE order_id = @OrderId FOR UPDATE",
                new { request.OrderId }, transaction: tx);

            if (existingPayment is not null)
            {
                await tx.RollbackAsync(ct);
                var dup = await paymentRepository.GetByOrderIdAsync(request.OrderId, ct);
                return Result<ProcessPaymentResponse>.Success(new ProcessPaymentResponse(
                    dup!.Id.Value, dup.Status.ToString(), dup.GatewayReference));
            }

            // ── 3. Create Payment aggregate ───────────────────────────────────
            var method = new PaymentMethod(
                request.Method.Type, request.Method.Last4,
                request.Method.ExpiryMonth, request.Method.ExpiryYear,
                request.Method.Token);

            var payment = Payment.Create(
                request.OrderId, request.CustomerId,
                request.Amount, request.Currency, method);

            // ── 4. DB FIRST: persist Pending payment ──────────────────────────
            // CRITICAL: insert the row before ANY gateway call.
            // If the gateway charges but the process crashes, we have a record
            // to reconcile. Without this record there is no way to know the
            // customer was charged.
            await InsertPaymentAsync(conn, tx, payment, method);

            await tx.CommitAsync(ct);
        }
        catch
        {
            await tx.RollbackAsync(ct);
            throw;
        }

        // ── 5. Gateway: Authorise (after DB commit, idempotency key = PaymentId) ──
        // Now that the Pending row is committed, we can call the gateway.
        // If this crashes, the Pending row exists and can be reconciled by
        // a background job or webhook from the gateway.
        var pendingPayment = await paymentRepository.GetByOrderIdAsync(request.OrderId, ct)
            ?? throw new InvalidOperationException("Payment record missing after insert");

        var method2 = new PaymentMethod(
            request.Method.Type, request.Method.Last4,
            request.Method.ExpiryMonth, request.Method.ExpiryYear,
            request.Method.Token);

        var authResult = await gateway.AuthoriseAsync(
            pendingPayment.Id.Value, request.OrderId,
            request.Amount, request.Currency, method2, ct);

        // ── 6. Update payment with auth result + write outbox ─────────────────
        await using var conn2 = await dataSource.OpenConnectionAsync(ct);
        await using var tx2   = await conn2.BeginTransactionAsync(ct);

        try
        {
            IIntegrationEvent outcomeEvent;
            string newStatus;

            if (authResult.IsSuccess)
            {
                pendingPayment.Authorise(authResult.GatewayReference!);
                newStatus    = pendingPayment.Status.ToString();
                outcomeEvent = new PaymentAuthorisedIntegrationEvent(
                    Guid.NewGuid(), pendingPayment.Id.Value.ToString(), DateTime.UtcNow,
                    request.OrderId, request.Amount, request.Currency,
                    authResult.GatewayReference!);
            }
            else
            {
                pendingPayment.Fail(authResult.FailureReason!, authResult.FailureCode!);
                newStatus    = pendingPayment.Status.ToString();
                outcomeEvent = new PaymentFailedIntegrationEvent(
                    Guid.NewGuid(), pendingPayment.Id.Value.ToString(), DateTime.UtcNow,
                    request.OrderId, authResult.FailureReason!, authResult.FailureCode!);
            }

            await conn2.ExecuteAsync(
                """
                UPDATE payments
                SET status            = @Status,
                    gateway_reference = @GatewayRef,
                    failure_reason    = @FailureReason,
                    failure_code      = @FailureCode,
                    updated_at        = NOW(),
                    version           = version + 1
                WHERE id = @Id
                """,
                new
                {
                    Status        = newStatus,
                    GatewayRef    = pendingPayment.GatewayReference,
                    FailureReason = pendingPayment.FailureReason,
                    FailureCode   = pendingPayment.FailureCode,
                    Id            = pendingPayment.Id.Value
                },
                transaction: tx2);

            await WriteOutboxAsync(conn2, tx2, outcomeEvent);
            await tx2.CommitAsync(ct);
        }
        catch
        {
            await tx2.RollbackAsync(ct);
            throw;
        }

        // ── 7. Capture is handled by PaymentCaptureWorker (background service) ──
        // The consumer thread is released here — handler is done.
        // PaymentCaptureWorker polls payments WHERE status='Authorised' and
        // captures them in parallel, then writes PaymentCaptured to the outbox.
        // This decouples the ~500ms Capture latency from the consumer pipeline.
        return Result<ProcessPaymentResponse>.Success(new ProcessPaymentResponse(
            pendingPayment.Id.Value,
            pendingPayment.Status.ToString(),
            pendingPayment.GatewayReference));
    }

    private async Task CaptureAsync(Payment payment, CancellationToken ct)
    {
        var captureResult = await gateway.CaptureAsync(
            payment.Id.Value, payment.GatewayReference!, payment.Amount, ct);

        await using var conn = await dataSource.OpenConnectionAsync(ct);
        await using var tx   = await conn.BeginTransactionAsync(ct);

        try
        {
            IIntegrationEvent outcomeEvent;

            if (captureResult.IsSuccess)
            {
                payment.Capture();
                outcomeEvent = new PaymentCapturedIntegrationEvent(
                    Guid.NewGuid(), payment.Id.Value.ToString(), DateTime.UtcNow,
                    payment.OrderId, payment.Amount, payment.Currency,
                    captureResult.GatewayReference!);
            }
            else
            {
                payment.Fail(captureResult.FailureReason!, captureResult.FailureCode!);
                outcomeEvent = new PaymentFailedIntegrationEvent(
                    Guid.NewGuid(), payment.Id.Value.ToString(), DateTime.UtcNow,
                    payment.OrderId, captureResult.FailureReason!, captureResult.FailureCode!);
            }

            await conn.ExecuteAsync(
                """
                UPDATE payments
                SET status            = @Status,
                    gateway_reference = @GatewayRef,
                    failure_reason    = @FailureReason,
                    failure_code      = @FailureCode,
                    attempt_count     = @AttemptCount,
                    updated_at        = NOW(),
                    version           = version + 1
                WHERE id = @Id
                """,
                new
                {
                    Status        = payment.Status.ToString(),
                    GatewayRef    = payment.GatewayReference,
                    FailureReason = payment.FailureReason,
                    FailureCode   = payment.FailureCode,
                    AttemptCount  = payment.AttemptCount,
                    Id            = payment.Id.Value
                },
                transaction: tx);

            await WriteOutboxAsync(conn, tx, outcomeEvent);
            await tx.CommitAsync(ct);
        }
        catch
        {
            await tx.RollbackAsync(ct);
            throw;
        }
    }

    private static async Task InsertPaymentAsync(
        NpgsqlConnection conn, NpgsqlTransaction tx,
        Payment payment, PaymentMethod method)
    {
        await conn.ExecuteAsync(
            """
            INSERT INTO payments (
                id, order_id, customer_id, amount, currency, status,
                method_type, method_last4, method_expiry_month, method_expiry_year, method_token,
                attempt_count, created_at, version)
            VALUES (
                @Id, @OrderId, @CustomerId, @Amount, @Currency, @Status,
                @MethodType, @MethodLast4, @MethodExpiryMonth, @MethodExpiryYear, @MethodToken,
                0, @CreatedAt, 0)
            ON CONFLICT (order_id) DO NOTHING
            """,
            new
            {
                Id                = payment.Id.Value,
                payment.OrderId,
                payment.CustomerId,
                payment.Amount,
                payment.Currency,
                Status            = payment.Status.ToString(),
                MethodType        = method.Type,
                MethodLast4       = method.Last4,
                MethodExpiryMonth = method.ExpiryMonth,
                MethodExpiryYear  = method.ExpiryYear,
                MethodToken       = method.Token,
                payment.CreatedAt
            },
            transaction: tx);
    }

    private static Task WriteOutboxAsync(
        NpgsqlConnection conn, NpgsqlTransaction tx, IIntegrationEvent evt) =>
        conn.ExecuteAsync(
            """
            INSERT INTO outbox_messages (id, aggregate_id, event_type, payload, occurred_on)
            VALUES (@Id, @AggregateId, @EventType, @Payload::jsonb, @OccurredOn)
            """,
            new
            {
                Id          = Guid.NewGuid(),
                evt.AggregateId,
                evt.EventType,
                Payload     = JsonSerializer.Serialize(evt, evt.GetType()),
                evt.OccurredOn
            },
            transaction: tx);
}
