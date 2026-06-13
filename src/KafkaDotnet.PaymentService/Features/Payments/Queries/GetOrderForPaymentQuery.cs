using Dapper;
using KafkaDotnet.SharedKernel.Abstractions;
using MediatR;
using System.Data;

namespace KafkaDotnet.PaymentService.Features.Payments.Queries;

// ── Query ─────────────────────────────────────────────────────────────────────

public sealed record GetOrderForPaymentQuery(string OrderId)
    : IRequest<Result<OrderPaymentDto>>;

/// <summary>
/// Minimal order projection consumed by the payment flow.
/// Reads from the orders DB (shared schema — same Postgres instance).
/// In a fully independent deployment, this would be a sync HTTP/gRPC call to OrderService.
/// </summary>
public sealed record OrderPaymentDto(
    Guid    OrderId,
    string  CustomerId,
    decimal TotalAmount,
    string  Currency,
    string  Status
);

// ── Handler ───────────────────────────────────────────────────────────────────

public sealed class GetOrderForPaymentHandler(IDbConnection db)
    : IRequestHandler<GetOrderForPaymentQuery, Result<OrderPaymentDto>>
{
    public async Task<Result<OrderPaymentDto>> Handle(
        GetOrderForPaymentQuery request, CancellationToken ct)
    {
        // Join orders + line items to compute total amount
        const string sql = """
            SELECT
                o.id          AS OrderId,
                o.customer_id AS CustomerId,
                o.status      AS Status,
                COALESCE(SUM(li.quantity * li.unit_price), 0) AS TotalAmount,
                'USD'         AS Currency
            FROM orders o
            LEFT JOIN order_line_items li ON li.order_id = o.id
            WHERE o.id = @OrderId
            GROUP BY o.id, o.customer_id, o.status
        """;

        var row = await db.QuerySingleOrDefaultAsync<OrderPaymentDto>(
            sql, new { OrderId = Guid.Parse(request.OrderId) });

        return row is null
            ? Result<OrderPaymentDto>.Failure($"Order {request.OrderId} not found")
            : Result<OrderPaymentDto>.Success(row);
    }
}
