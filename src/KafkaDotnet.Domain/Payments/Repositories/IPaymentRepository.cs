using KafkaDotnet.Domain.Payments.Aggregates;

namespace KafkaDotnet.Domain.Payments.Repositories;

public interface IPaymentRepository
{
    Task<Payment?> GetByIdAsync(Guid id, CancellationToken ct = default);
    Task<Payment?> GetByIdForUpdateAsync(Guid id, CancellationToken ct = default);
    Task<Payment?> GetByOrderIdAsync(string orderId, CancellationToken ct = default);
    Task AddAsync(Payment payment, CancellationToken ct = default);
    Task UpdateAsync(Payment payment, CancellationToken ct = default);
}
