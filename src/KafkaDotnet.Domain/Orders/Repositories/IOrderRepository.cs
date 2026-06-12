using KafkaDotnet.Domain.Orders.Aggregates;

namespace KafkaDotnet.Domain.Orders.Repositories;

public interface IOrderRepository
{
    /// <summary>Read-only (no tracking). Use for queries.</summary>
    Task<Order?> GetByIdAsync(Guid id, CancellationToken ct = default);

    /// <summary>Tracked. Use before mutating and calling SaveChangesAsync.</summary>
    Task<Order?> GetByIdForUpdateAsync(Guid id, CancellationToken ct = default);

    Task AddAsync(Order order, CancellationToken ct = default);
    Task UpdateAsync(Order order, CancellationToken ct = default);
}
