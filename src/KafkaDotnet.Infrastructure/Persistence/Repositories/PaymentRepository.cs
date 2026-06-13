using Dapper;
using KafkaDotnet.Domain.Payments.Aggregates;
using KafkaDotnet.Domain.Payments.Repositories;
using Npgsql;

namespace KafkaDotnet.Infrastructure.Persistence.Repositories;

public sealed class PaymentRepository(NpgsqlDataSource dataSource) : IPaymentRepository
{
    public async Task<Payment?> GetByIdAsync(Guid id, CancellationToken ct = default)
    {
        await using var conn = await dataSource.OpenConnectionAsync(ct);
        return await QueryPaymentAsync(conn, "WHERE id = @Id", new { Id = id });
    }

    public async Task<Payment?> GetByIdForUpdateAsync(Guid id, CancellationToken ct = default)
    {
        await using var conn = await dataSource.OpenConnectionAsync(ct);
        return await QueryPaymentAsync(conn, "WHERE id = @Id FOR UPDATE", new { Id = id });
    }

    public async Task<Payment?> GetByOrderIdAsync(string orderId, CancellationToken ct = default)
    {
        await using var conn = await dataSource.OpenConnectionAsync(ct);
        return await QueryPaymentAsync(conn, "WHERE order_id = @OrderId", new { OrderId = orderId });
    }

    public async Task AddAsync(Payment payment, CancellationToken ct = default)
    {
        await using var conn = await dataSource.OpenConnectionAsync(ct);
        await conn.ExecuteAsync(
            """
            INSERT INTO payments (
                id, order_id, customer_id, amount, currency, status,
                gateway_reference, failure_reason, failure_code, attempt_count,
                method_type, method_last4, method_expiry_month, method_expiry_year, method_token,
                created_at, version)
            VALUES (
                @Id, @OrderId, @CustomerId, @Amount, @Currency, @Status,
                @GatewayReference, @FailureReason, @FailureCode, @AttemptCount,
                @MethodType, @MethodLast4, @MethodExpiryMonth, @MethodExpiryYear, @MethodToken,
                @CreatedAt, 0)
            """,
            MapToParams(payment));
    }

    public async Task UpdateAsync(Payment payment, CancellationToken ct = default)
    {
        await using var conn = await dataSource.OpenConnectionAsync(ct);
        await conn.ExecuteAsync(
            """
            UPDATE payments
            SET status            = @Status,
                gateway_reference = @GatewayReference,
                failure_reason    = @FailureReason,
                failure_code      = @FailureCode,
                attempt_count     = @AttemptCount,
                updated_at        = NOW(),
                version           = version + 1
            WHERE id = @Id
            """,
            MapToParams(payment));
    }

    private static async Task<Payment?> QueryPaymentAsync(
        NpgsqlConnection conn, string whereClause, object param)
    {
        var row = await conn.QuerySingleOrDefaultAsync<PaymentRow>(
            $"""
            SELECT id, order_id AS OrderId, customer_id AS CustomerId,
                   amount, currency, status,
                   gateway_reference AS GatewayReference,
                   failure_reason AS FailureReason, failure_code AS FailureCode,
                   attempt_count AS AttemptCount,
                   method_type AS MethodType, method_last4 AS MethodLast4,
                   method_expiry_month AS MethodExpiryMonth, method_expiry_year AS MethodExpiryYear,
                   method_token AS MethodToken,
                   created_at AS CreatedAt, updated_at AS UpdatedAt, version
            FROM payments {whereClause}
            """,
            param);

        return row is null ? null : MapToPayment(row);
    }

    private static Payment MapToPayment(PaymentRow row)
    {
        var payment = (Payment)System.Runtime.CompilerServices.RuntimeHelpers
            .GetUninitializedObject(typeof(Payment));
        var t = typeof(Payment);
        t.GetProperty("Id")!.SetValue(payment, new PaymentId(row.Id));
        t.GetProperty("OrderId")!.SetValue(payment, row.OrderId);
        t.GetProperty("CustomerId")!.SetValue(payment, row.CustomerId);
        t.GetProperty("Amount")!.SetValue(payment, row.Amount);
        t.GetProperty("Currency")!.SetValue(payment, row.Currency);
        t.GetProperty("Status")!.SetValue(payment, Enum.Parse<PaymentStatus>(row.Status));
        t.GetProperty("GatewayReference")!.SetValue(payment, row.GatewayReference);
        t.GetProperty("FailureReason")!.SetValue(payment, row.FailureReason);
        t.GetProperty("FailureCode")!.SetValue(payment, row.FailureCode);
        t.GetProperty("AttemptCount")!.SetValue(payment, row.AttemptCount);
        t.GetProperty("CreatedAt")!.SetValue(payment, row.CreatedAt);
        t.GetProperty("UpdatedAt")!.SetValue(payment, row.UpdatedAt);
        t.GetProperty("Method")!.SetValue(payment, new PaymentMethod(
            row.MethodType, row.MethodLast4, row.MethodExpiryMonth, row.MethodExpiryYear, row.MethodToken));
        return payment;
    }

    private static object MapToParams(Payment p) => new
    {
        Id = p.Id.Value, p.OrderId, p.CustomerId, p.Amount, p.Currency,
        Status = p.Status.ToString(), p.GatewayReference, p.FailureReason, p.FailureCode, p.AttemptCount,
        MethodType = p.Method.Type, MethodLast4 = p.Method.Last4,
        MethodExpiryMonth = p.Method.ExpiryMonth, MethodExpiryYear = p.Method.ExpiryYear,
        MethodToken = p.Method.Token, p.CreatedAt
    };

    private sealed record PaymentRow(
        Guid Id, string OrderId, string CustomerId,
        decimal Amount, string Currency, string Status,
        string? GatewayReference, string? FailureReason, string? FailureCode,
        int AttemptCount,
        string MethodType, string MethodLast4, string MethodExpiryMonth,
        string MethodExpiryYear, string MethodToken,
        DateTime CreatedAt, DateTime? UpdatedAt, int Version);
}
