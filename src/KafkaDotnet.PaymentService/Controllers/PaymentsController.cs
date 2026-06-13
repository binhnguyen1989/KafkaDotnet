using Dapper;
using KafkaDotnet.SharedKernel.Abstractions;
using MediatR;
using Microsoft.AspNetCore.Mvc;
using System.Data;

namespace KafkaDotnet.PaymentService.Controllers;

[ApiController]
[Route("api/payments")]
public sealed class PaymentsController(IMediator mediator) : ControllerBase
{
    [HttpGet("{id:guid}")]
    [ProducesResponseType<PaymentDetailDto>(StatusCodes.Status200OK)]
    [ProducesResponseType(StatusCodes.Status404NotFound)]
    public async Task<IActionResult> GetPayment(Guid id, CancellationToken ct)
    {
        var result = await mediator.Send(new GetPaymentQuery(id), ct);
        return result.IsSuccess ? Ok(result.Value) : NotFound(new { message = result.Error });
    }

    [HttpGet("by-order/{orderId}")]
    [ProducesResponseType<PaymentDetailDto>(StatusCodes.Status200OK)]
    [ProducesResponseType(StatusCodes.Status404NotFound)]
    public async Task<IActionResult> GetByOrder(string orderId, CancellationToken ct)
    {
        var result = await mediator.Send(new GetPaymentByOrderQuery(orderId), ct);
        return result.IsSuccess ? Ok(result.Value) : NotFound(new { message = result.Error });
    }
}

// ── Queries ───────────────────────────────────────────────────────────────────

public sealed record GetPaymentQuery(Guid PaymentId) : IRequest<Result<PaymentDetailDto>>;
public sealed record GetPaymentByOrderQuery(string OrderId) : IRequest<Result<PaymentDetailDto>>;

public sealed record PaymentDetailDto(
    Guid     PaymentId,
    string   OrderId,
    string   CustomerId,
    decimal  Amount,
    string   Currency,
    string   Status,
    string?  GatewayReference,
    string?  FailureReason,
    string?  FailureCode,
    int      AttemptCount,
    string   MethodType,
    string   MethodLast4,
    DateTime CreatedAt,
    DateTime? UpdatedAt
);

// ── Handlers ──────────────────────────────────────────────────────────────────

public sealed class GetPaymentHandler(IDbConnection db)
    : IRequestHandler<GetPaymentQuery, Result<PaymentDetailDto>>,
      IRequestHandler<GetPaymentByOrderQuery, Result<PaymentDetailDto>>
{
    private const string SelectSql = """
        SELECT id AS PaymentId, order_id AS OrderId, customer_id AS CustomerId,
               amount, currency, status, gateway_reference AS GatewayReference,
               failure_reason AS FailureReason, failure_code AS FailureCode,
               attempt_count AS AttemptCount, method_type AS MethodType,
               method_last4 AS MethodLast4, created_at AS CreatedAt, updated_at AS UpdatedAt
        FROM payments
        """;

    public async Task<Result<PaymentDetailDto>> Handle(GetPaymentQuery r, CancellationToken ct)
    {
        var row = await db.QuerySingleOrDefaultAsync<PaymentDetailDto>(
            $"{SelectSql} WHERE id = @Id", new { Id = r.PaymentId });
        return row is null
            ? Result<PaymentDetailDto>.Failure($"Payment {r.PaymentId} not found")
            : Result<PaymentDetailDto>.Success(row);
    }

    public async Task<Result<PaymentDetailDto>> Handle(GetPaymentByOrderQuery r, CancellationToken ct)
    {
        var row = await db.QuerySingleOrDefaultAsync<PaymentDetailDto>(
            $"{SelectSql} WHERE order_id = @OrderId", new { r.OrderId });
        return row is null
            ? Result<PaymentDetailDto>.Failure($"No payment for order {r.OrderId}")
            : Result<PaymentDetailDto>.Success(row);
    }
}
