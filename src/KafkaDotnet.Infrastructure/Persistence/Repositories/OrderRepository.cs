using KafkaDotnet.Domain.Orders.Aggregates;
using KafkaDotnet.Domain.Orders.Repositories;
using KafkaDotnet.Infrastructure.Persistence;
using Microsoft.EntityFrameworkCore;

namespace KafkaDotnet.Infrastructure.Persistence.Repositories;

public sealed class OrderRepository(AppDbContext db) : IOrderRepository
{
    public async Task<Order?> GetByIdAsync(Guid id, CancellationToken ct = default)
    {
        var orderId = new OrderId(id);

        // EF Core loads Owned types (LineItems) automatically via OwnsMany —
        // no explicit Include needed; they are always fetched with the owner.
        return await db.Orders
            .AsNoTracking()
            .FirstOrDefaultAsync(o => o.Id == orderId, ct);
    }

    public async Task<Order?> GetByIdForUpdateAsync(Guid id, CancellationToken ct = default)
    {
        var orderId = new OrderId(id);

        // Tracked version — used when we intend to mutate and save
        return await db.Orders
            .FirstOrDefaultAsync(o => o.Id == orderId, ct);
    }

    public async Task AddAsync(Order order, CancellationToken ct = default) =>
        await db.Orders.AddAsync(order, ct);

    public Task UpdateAsync(Order order, CancellationToken ct = default)
    {
        db.Orders.Update(order);
        return Task.CompletedTask;
    }
}
