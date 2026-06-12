using Dapper;
using KafkaDotnet.Contracts.Events;
using KafkaDotnet.SharedKernel.Abstractions;
using MediatR;
using System.Data;

namespace KafkaDotnet.OrderService.Features.Orders.Queries;

// ── Query / Response ──────────────────────────────────────────────────────────

public sealed record GetOrderQuery(Guid OrderId) : IRequest<Result<OrderDetailDto>>;

public sealed record OrderDetailDto(
    Guid OrderId,
    string CustomerId,
    string Status,
    decimal TotalAmount,
    DateTime CreatedAt,
    DateTime? UpdatedAt,
    List<OrderLineItemDto> LineItems
);

// ── Handler (Dapper read side — no EF tracking overhead) ─────────────────────

public sealed class GetOrderHandler(IDbConnection db)
    : IRequestHandler<GetOrderQuery, Result<OrderDetailDto>>
{
    public async Task<Result<OrderDetailDto>> Handle(GetOrderQuery request, CancellationToken ct)
    {
        const string orderSql = """
            SELECT id          AS OrderId,
                   customer_id AS CustomerId,
                   status      AS Status,
                   created_at  AS CreatedAt,
                   updated_at  AS UpdatedAt
            FROM orders
            WHERE id = @OrderId
        """;

        const string lineItemsSql = """
            SELECT product_id   AS ProductId,
                   product_name AS ProductName,
                   quantity     AS Quantity,
                   unit_price   AS UnitPrice
            FROM order_line_items
            WHERE order_id = @OrderId
        """;

        var order = await db.QuerySingleOrDefaultAsync<OrderRow>(orderSql, new { request.OrderId });

        if (order is null)
            return Result<OrderDetailDto>.Failure($"Order {request.OrderId} not found");

        var lineItems = (await db.QueryAsync<OrderLineItemDto>(lineItemsSql, new { request.OrderId })).ToList();
        var total     = lineItems.Sum(l => l.UnitPrice * l.Quantity);

        return Result<OrderDetailDto>.Success(new OrderDetailDto(
            order.OrderId,
            order.CustomerId,
            order.Status,
            total,
            order.CreatedAt,
            order.UpdatedAt,
            lineItems
        ));
    }

    private sealed record OrderRow(
        Guid OrderId, string CustomerId, string Status, DateTime CreatedAt, DateTime? UpdatedAt);
}
