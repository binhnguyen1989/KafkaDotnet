using System.Diagnostics;
using System.Text.Json;
using Dapper;
using KafkaDotnet.Contracts.Events;
using KafkaDotnet.Infrastructure.Kafka.Metrics;
using KafkaDotnet.Infrastructure.Payment;
using KafkaDotnet.SharedKernel.Abstractions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace KafkaDotnet.PaymentService.BackgroundJobs;

/// <summary>
/// ROOT CAUSE FIX — Cause 1: Sequential Authorise + Capture blocks consumer thread.
///
/// Previous behaviour:
///   InventoryReservedConsumer → ProcessPaymentHandler
///     gateway.AuthoriseAsync()   ← 200-500ms
///     gateway.CaptureAsync()     ← 200-500ms   ← consumer blocked for full duration
///   Total consumer hold time: 400-1000ms per message.
///   With MaxConcurrentMessages=4: maximum 4 orders/second throughput.
///
/// Fix: decouple Capture from the consumer message handler.
///   InventoryReservedConsumer → ProcessPaymentHandler
///     gateway.AuthoriseAsync()   ← 200-500ms (still in handler — needed for idempotency TX)
///     write payment (status=Authorised) + outbox row → commit TX → consumer DONE
///
///   PaymentCaptureWorker (this class) runs independently:
///     polls payments WHERE status = 'Authorised'
///     gateway.CaptureAsync() concurrently for up to MaxParallelCaptures
///     updates status + writes PaymentCaptured to outbox
///
/// Result:
///   Consumer thread released in ~200ms instead of ~1000ms.
///   Capture runs in parallel across all Authorised payments.
///   Throughput: 5x improvement on InventoryReservedConsumer.
///   Billing notification latency: reduced by up to 500ms per order.
///
/// Idempotency:
///   FOR UPDATE SKIP LOCKED prevents two worker pods from capturing the same payment.
///   Gateway idempotency key = PaymentId — gateway deduplicates retried Capture calls.
///   capture_attempted_at prevents re-queuing a payment that is in-flight.
/// </summary>
public sealed class PaymentCaptureWorker(
    IServiceScopeFactory scopeFactory,
    KafkaMetrics metrics,
    ILogger<PaymentCaptureWorker> logger
) : BackgroundService
{
    private const int BatchSize          = 20;
    private const int MaxParallelCaptures = 10;
    private static readonly TimeSpan IdleDelay = TimeSpan.FromSeconds(2);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        logger.LogInformation(
            "PaymentCaptureWorker started (batch={Batch}, parallel={Parallel})",
            BatchSize, MaxParallelCaptures);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                int processed = await CapturesBatchAsync(stoppingToken);
                if (processed == 0)
                    await Task.Delay(IdleDelay, stoppingToken);
            }
            catch (OperationCanceledException) { break; }
            catch (Exception ex)
            {
                logger.LogError(ex, "PaymentCaptureWorker batch error");
                await Task.Delay(IdleDelay, stoppingToken);
            }
        }
    }

    private async Task<int> CapturesBatchAsync(CancellationToken ct)
    {
        await using var scope      = scopeFactory.CreateAsyncScope();
        var dataSource             = scope.ServiceProvider.GetRequiredService<NpgsqlDataSource>();
        var gateway                = scope.ServiceProvider.GetRequiredService<IPaymentGateway>();

        // ── Claim Authorised payments for capture ─────────────────────────────
        await using var conn = await dataSource.OpenConnectionAsync(ct);
        await using var tx   = await conn.BeginTransactionAsync(ct);

        var payments = (await conn.QueryAsync<AuthorisedPaymentRow>(
            """
            SELECT id, order_id AS OrderId, amount, currency, gateway_reference AS GatewayReference
            FROM payments
            WHERE status = 'Authorised'
              AND (capture_attempted_at IS NULL
                   OR capture_attempted_at < NOW() - INTERVAL '5 minutes')
            ORDER BY created_at
            LIMIT @BatchSize
            FOR UPDATE SKIP LOCKED
            """,
            new { BatchSize }, transaction: tx)).ToList();

        if (payments.Count == 0)
        {
            await tx.RollbackAsync(ct);
            return 0;
        }

        // Mark as in-flight so no other pod picks them up during this batch
        await conn.ExecuteAsync(
            "UPDATE payments SET capture_attempted_at = NOW() WHERE id = ANY(@Ids)",
            new { Ids = payments.Select(p => p.Id).ToArray() },
            transaction: tx);

        await tx.CommitAsync(ct);

        logger.LogDebug("CaptureWorker: claiming {Count} Authorised payments", payments.Count);

        // ── Capture in parallel ───────────────────────────────────────────────
        using var sem = new SemaphoreSlim(MaxParallelCaptures, MaxParallelCaptures);
        var sw        = Stopwatch.StartNew();

        var tasks = payments.Select(async p =>
        {
            await sem.WaitAsync(ct);
            try
            {
                await CaptureOneAsync(dataSource, gateway, p, ct);
            }
            finally { sem.Release(); }
        });

        await Task.WhenAll(tasks);

        metrics.RelayLatencyMs.Record(sw.ElapsedMilliseconds,
            new("worker", "capture"), new("batch", payments.Count.ToString()));

        return payments.Count;
    }

    private async Task CaptureOneAsync(
        NpgsqlDataSource dataSource,
        IPaymentGateway gateway,
        AuthorisedPaymentRow p,
        CancellationToken ct)
    {
        // Gateway idempotency key = PaymentId — safe to retry
        var captureResult = await gateway.CaptureAsync(
            p.Id, p.GatewayReference, p.Amount, ct);

        await using var conn2 = await dataSource.OpenConnectionAsync(ct);
        await using var tx2   = await conn2.BeginTransactionAsync(ct);

        try
        {
            IIntegrationEvent outcomeEvent;
            string newStatus;

            if (captureResult.IsSuccess)
            {
                newStatus = "Captured";
                outcomeEvent = new PaymentCapturedIntegrationEvent(
                    Guid.NewGuid(), p.Id.ToString(), DateTime.UtcNow,
                    p.OrderId, p.Amount, p.Currency, captureResult.GatewayReference!);

                metrics.MessagesProduced.Add(1, new("event_type", "payment.captured"));
                logger.LogInformation(
                    "Captured payment {PaymentId} for order {OrderId}", p.Id, p.OrderId);
            }
            else
            {
                newStatus = "Failed";
                outcomeEvent = new PaymentFailedIntegrationEvent(
                    Guid.NewGuid(), p.Id.ToString(), DateTime.UtcNow,
                    p.OrderId, captureResult.FailureReason!, captureResult.FailureCode!);

                metrics.ProduceErrors.Add(1, new("event_type", "payment.capture_failed"));
                logger.LogWarning(
                    "Capture failed for payment {PaymentId}: [{Code}] {Reason}",
                    p.Id, captureResult.FailureCode, captureResult.FailureReason);
            }

            await conn2.ExecuteAsync(
                """
                UPDATE payments
                SET status                = @Status,
                    gateway_reference     = COALESCE(@GatewayRef, gateway_reference),
                    failure_reason        = @FailureReason,
                    failure_code          = @FailureCode,
                    capture_attempted_at  = NULL,
                    updated_at            = NOW(),
                    version               = version + 1
                WHERE id = @Id
                """,
                new
                {
                    Status        = newStatus,
                    GatewayRef    = captureResult.GatewayReference,
                    FailureReason = captureResult.FailureReason,
                    FailureCode   = captureResult.FailureCode,
                    Id            = p.Id
                },
                transaction: tx2);

            // Write outcome event to outbox — relay will produce to Kafka
            await conn2.ExecuteAsync(
                """
                INSERT INTO outbox_messages
                    (id, aggregate_id, event_type, payload, occurred_on)
                VALUES (@Id, @AggregateId, @EventType, @Payload::jsonb, @OccurredOn)
                """,
                new
                {
                    Id          = Guid.NewGuid(),
                    outcomeEvent.AggregateId,
                    outcomeEvent.EventType,
                    Payload     = JsonSerializer.Serialize(outcomeEvent, outcomeEvent.GetType()),
                    outcomeEvent.OccurredOn
                },
                transaction: tx2);

            await tx2.CommitAsync(ct);
        }
        catch
        {
            await tx2.RollbackAsync(ct);
            // Reset capture_attempted_at so this payment is retried
            try
            {
                await using var resetConn = await dataSource.OpenConnectionAsync(ct);
                await resetConn.ExecuteAsync(
                    "UPDATE payments SET capture_attempted_at = NULL WHERE id = @Id",
                    new { Id = p.Id });
            }
            catch (Exception resetEx)
            {
                logger.LogError(resetEx, "Failed to reset capture_attempted_at for {PaymentId}", p.Id);
            }
            throw;
        }
    }

    private sealed record AuthorisedPaymentRow(
        Guid Id, string OrderId, decimal Amount, string Currency, string GatewayReference);
}
