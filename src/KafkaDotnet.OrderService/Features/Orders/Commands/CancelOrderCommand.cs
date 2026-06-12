using FluentValidation;
using KafkaDotnet.Contracts.Events;
using KafkaDotnet.Domain.Orders.Repositories;
using KafkaDotnet.Infrastructure.Persistence;
using KafkaDotnet.SharedKernel.Abstractions;
using MediatR;

namespace KafkaDotnet.OrderService.Features.Orders.Commands;

// ── Command ───────────────────────────────────────────────────────────────────

public sealed record CancelOrderCommand(Guid OrderId, string Reason)
    : IRequest<Result>;

// ── Validator ─────────────────────────────────────────────────────────────────

public sealed class CancelOrderValidator : AbstractValidator<CancelOrderCommand>
{
    public CancelOrderValidator()
    {
        RuleFor(x => x.OrderId).NotEmpty();
        RuleFor(x => x.Reason).NotEmpty().MaximumLength(500);
    }
}

// ── Handler ───────────────────────────────────────────────────────────────────

public sealed class CancelOrderHandler(
    IOrderRepository orderRepository,
    IOutboxWriter outboxWriter,
    AppDbContext db
) : IRequestHandler<CancelOrderCommand, Result>
{
    public async Task<Result> Handle(CancelOrderCommand request, CancellationToken ct)
    {
        var order = await orderRepository.GetByIdForUpdateAsync(request.OrderId, ct);

        if (order is null)
            return Result.Failure($"Order {request.OrderId} not found");

        try
        {
            order.Cancel(request.Reason);
        }
        catch (InvalidOperationException ex)
        {
            return Result.Failure(ex.Message);
        }

        await orderRepository.UpdateAsync(order, ct);

        await outboxWriter.WriteAsync(new OrderCancelledIntegrationEvent(
            EventId:     Guid.NewGuid(),
            AggregateId: order.Id.Value.ToString(),
            OccurredOn:  DateTime.UtcNow,
            Reason:      request.Reason
        ), ct);

        await db.SaveChangesAsync(ct);

        return Result.Success();
    }
}
