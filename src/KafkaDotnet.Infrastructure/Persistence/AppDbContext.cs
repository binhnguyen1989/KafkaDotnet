using KafkaDotnet.Domain.Orders.Aggregates;
using KafkaDotnet.Domain.Payments.Aggregates;
using KafkaDotnet.Infrastructure.Kafka.Outbox;
using KafkaDotnet.SharedKernel.Domain;
using Microsoft.EntityFrameworkCore;
using MediatR;

namespace KafkaDotnet.Infrastructure.Persistence;

public sealed class AppDbContext(
    DbContextOptions<AppDbContext> options,
    IMediator mediator
) : DbContext(options)
{
    public DbSet<Order>   Orders   => Set<Order>();
    public DbSet<Payment> Payments => Set<Payment>();
    public DbSet<OutboxMessage> OutboxMessages => Set<OutboxMessage>();
    public DbSet<ProcessedMessage> ProcessedMessages => Set<ProcessedMessage>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.ApplyConfigurationsFromAssembly(typeof(AppDbContext).Assembly);
    }

    public override async Task<int> SaveChangesAsync(CancellationToken ct = default)
    {
        // Collect ALL aggregates regardless of TId type via the marker interface
        var domainEvents = ChangeTracker.Entries<IHasDomainEvents>()
            .SelectMany(e => e.Entity.DomainEvents)
            .ToList();

        // Clear first so handlers that trigger further saves don't re-publish
        foreach (var entry in ChangeTracker.Entries<IHasDomainEvents>())
            entry.Entity.ClearDomainEvents();

        var result = await base.SaveChangesAsync(ct);

        // Dispatch AFTER saving so EventId/AggregateId are stable
        foreach (var evt in domainEvents)
            await mediator.Publish(evt, ct);

        return result;
    }
}
