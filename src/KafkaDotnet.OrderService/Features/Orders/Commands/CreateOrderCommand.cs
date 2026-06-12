using FluentValidation;
using KafkaDotnet.Contracts.Events;
using KafkaDotnet.Domain.Orders.Aggregates;
using KafkaDotnet.Domain.Orders.Repositories;
using KafkaDotnet.Infrastructure.Persistence;
using KafkaDotnet.SharedKernel.Abstractions;
using MediatR;

namespace KafkaDotnet.OrderService.Features.Orders.Commands;

// ── Command ───────────────────────────────────────────────────────────────────

public sealed record CreateOrderCommand(
    string CustomerId,
    List<CreateOrderLineItemDto> LineItems
) : IRequest<Result<CreateOrderResponse>>;

public sealed record CreateOrderLineItemDto(
    string ProductId,
    string ProductName,
    int Quantity,
    decimal UnitPrice
);

public sealed record CreateOrderResponse(Guid OrderId, string Status, decimal TotalAmount);

// ── Validator ─────────────────────────────────────────────────────────────────

public sealed class CreateOrderValidator : AbstractValidator<CreateOrderCommand>
{
    public CreateOrderValidator()
    {
        RuleFor(x => x.CustomerId).NotEmpty().MaximumLength(100);
        RuleFor(x => x.LineItems).NotEmpty().WithMessage("Order must have at least one item");
        RuleForEach(x => x.LineItems).ChildRules(item =>
        {
            item.RuleFor(i => i.ProductId).NotEmpty();
            item.RuleFor(i => i.Quantity).GreaterThan(0);
            item.RuleFor(i => i.UnitPrice).GreaterThan(0);
        });
    }
}

// ── Handler ───────────────────────────────────────────────────────────────────

public sealed class CreateOrderHandler(
    IOrderRepository orderRepository,
    IOutboxWriter outboxWriter,
    AppDbContext db
) : IRequestHandler<CreateOrderCommand, Result<CreateOrderResponse>>
{
    public async Task<Result<CreateOrderResponse>> Handle(
        CreateOrderCommand request,
        CancellationToken ct)
    {
        var items = request.LineItems
            .Select(l => (l.ProductId, l.ProductName, l.Quantity, new Money(l.UnitPrice, "USD")))
            .ToList();

        var order = Order.Create(request.CustomerId, items);

        // ── Single atomic transaction: aggregate + outbox row ─────────────────
        await orderRepository.AddAsync(order, ct);

        // Domain event handler writes the integration event to the outbox (same TX)
        var integrationEvent = new OrderCreatedIntegrationEvent(
            EventId: Guid.NewGuid(),
            AggregateId: order.Id.Value.ToString(),
            OccurredOn: DateTime.UtcNow,
            CustomerId: order.CustomerId,
            Status: order.Status.ToString(),
            TotalAmount: order.TotalAmount.Amount,
            LineItems: order.LineItems
                .Select(l => new OrderLineItemDto(l.ProductId, l.ProductName, l.Quantity, l.UnitPrice.Amount))
                .ToList()
        );

        await outboxWriter.WriteAsync(integrationEvent, ct);

        // SaveChangesAsync dispatches domain events + commits aggregate + outbox atomically
        await db.SaveChangesAsync(ct);

        return Result<CreateOrderResponse>.Success(new CreateOrderResponse(
            order.Id.Value,
            order.Status.ToString(),
            order.TotalAmount.Amount
        ));
    }
}
