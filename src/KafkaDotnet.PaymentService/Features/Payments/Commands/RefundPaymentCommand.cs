using Dapper;
using KafkaDotnet.Contracts.Events;
using KafkaDotnet.Domain.Payments.Repositories;
using KafkaDotnet.Infrastructure.Payment;
using KafkaDotnet.SharedKernel.Abstractions;
using MediatR;
using Npgsql;
using System.Text.Json;

namespace KafkaDotnet.PaymentService.Features.Payments.Commands;

public sealed record RefundPaymentCommand(
    Guid   EventId,       // idempotency key — from the triggering Kafka message
    string OrderId,
    string Reason
) : IRequest<Result>;

public sealed class RefundPaymentHandler(
    IPaymentRepository paymentRepository,
    IPaymentGateway gateway,
    NpgsqlDataSource dataSource
) : IRequestHandler<RefundPaymentCommand, Result>
{
    public async Task<Result> Handle(RefundPaymentCommand request, CancellationToken ct)
    {
        var payment = await paymentRepository.GetByOrderIdAsync(request.OrderId, ct);
        if (payment is null)
            return Result.Failure($"No payment found for order {request.OrderId}");

        if (payment.Status != Domain.Payments.Aggregates.PaymentStatus.Captured)
            return Result.Failure($"Cannot refund payment in status {payment.Status}");

        await using var conn = await dataSource.OpenConnectionAsync(ct);
        await using var tx   = await conn.BeginTransactionAsync(ct);

        try
        {
            // Idempotency check
            var inserted = await conn.ExecuteScalarAsync<Guid?>(
                """
                INSERT INTO processed_messages (consumer_group, event_id, processed_at)
                VALUES ('payment-service-refund', @EventId, @Now)
                ON CONFLICT (consumer_group, event_id) DO NOTHING
                RETURNING event_id
                """,
                new { request.EventId, Now = DateTime.UtcNow }, transaction: tx);

            if (inserted is null)
            {
                await tx.RollbackAsync(ct);
                return Result.Success(); // duplicate — already refunded
            }

            // Call gateway
            var result = await gateway.RefundAsync(
                request.EventId, payment.GatewayReference!,
                payment.Amount, payment.Currency, ct);

            if (!result.IsSuccess)
            {
                await tx.RollbackAsync(ct);
                return Result.Failure($"Gateway refund failed: {result.FailureReason}");
            }

            payment.ConfirmRefund(result.GatewayReference!);

            await conn.ExecuteAsync(
                "UPDATE payments SET status = @Status, gateway_reference = @Ref, updated_at = NOW(), version = version + 1 WHERE id = @Id",
                new { Status = payment.Status.ToString(), Ref = result.GatewayReference, Id = payment.Id.Value },
                transaction: tx);

            await conn.ExecuteAsync(
                """
                INSERT INTO outbox_messages (id, aggregate_id, event_type, payload, occurred_on)
                VALUES (@Id, @AggregateId, @EventType, @Payload::jsonb, @OccurredOn)
                """,
                new
                {
                    Id          = Guid.NewGuid(),
                    AggregateId = payment.Id.Value.ToString(),
                    EventType   = "payment.refunded",
                    Payload     = JsonSerializer.Serialize(new PaymentRefundedIntegrationEvent(
                        Guid.NewGuid(), payment.Id.Value.ToString(), DateTime.UtcNow,
                        payment.OrderId, payment.Amount, payment.Currency,
                        result.GatewayReference!)),
                    OccurredOn  = DateTime.UtcNow
                },
                transaction: tx);

            await tx.CommitAsync(ct);
            return Result.Success();
        }
        catch
        {
            await tx.RollbackAsync(ct);
            throw;
        }
    }
}
