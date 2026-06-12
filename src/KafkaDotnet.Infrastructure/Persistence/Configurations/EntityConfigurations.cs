using KafkaDotnet.Domain.Orders.Aggregates;
using KafkaDotnet.Infrastructure.Kafka.Outbox;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Metadata.Builders;

namespace KafkaDotnet.Infrastructure.Persistence.Configurations;

// ── Order ─────────────────────────────────────────────────────────────────────

internal sealed class OrderConfiguration : IEntityTypeConfiguration<Order>
{
    public void Configure(EntityTypeBuilder<Order> builder)
    {
        builder.ToTable("orders");

        builder.HasKey(o => o.Id);
        builder.Property(o => o.Id)
            .HasConversion(id => id.Value, v => new OrderId(v))
            .HasColumnName("id");

        builder.Property(o => o.CustomerId).HasColumnName("customer_id").IsRequired();
        builder.Property(o => o.Status).HasColumnName("status")
            .HasConversion<string>();
        builder.Property(o => o.CreatedAt).HasColumnName("created_at");
        builder.Property(o => o.UpdatedAt).HasColumnName("updated_at");
        builder.Property(o => o.Version).HasColumnName("version").IsConcurrencyToken();

        // Money value object as owned
        builder.OwnsMany(o => o.LineItems, li =>
        {
            li.ToTable("order_line_items");
            li.HasKey(l => l.Id);
            li.Property(l => l.Id).HasColumnName("id");
            li.Property(l => l.ProductId).HasColumnName("product_id");
            li.Property(l => l.ProductName).HasColumnName("product_name");
            li.Property(l => l.Quantity).HasColumnName("quantity");
            li.OwnsOne(l => l.UnitPrice, p =>
            {
                p.Property(m => m.Amount).HasColumnName("unit_price");
                p.Property(m => m.Currency).HasColumnName("currency");
            });
        });
    }
}

// ── Outbox ────────────────────────────────────────────────────────────────────

internal sealed class OutboxMessageConfiguration : IEntityTypeConfiguration<OutboxMessage>
{
    public void Configure(EntityTypeBuilder<OutboxMessage> builder)
    {
        builder.ToTable("outbox_messages");
        builder.HasKey(m => m.Id);
        builder.Property(m => m.Id).HasColumnName("id");
        builder.Property(m => m.AggregateId).HasColumnName("aggregate_id").IsRequired();
        builder.Property(m => m.EventType).HasColumnName("event_type").IsRequired().HasMaxLength(200);
        builder.Property(m => m.Payload).HasColumnName("payload").HasColumnType("jsonb").IsRequired();
        builder.Property(m => m.OccurredOn).HasColumnName("occurred_on");
        builder.Property(m => m.ProcessedAt).HasColumnName("processed_at");
        builder.Property(m => m.Error).HasColumnName("error");
        builder.Property(m => m.RetryCount).HasColumnName("retry_count");

        builder.HasIndex(m => m.ProcessedAt).HasDatabaseName("ix_outbox_processed_at");
        builder.HasIndex(m => new { m.ProcessedAt, m.OccurredOn })
            .HasDatabaseName("ix_outbox_relay_poll");
    }
}

// ── ProcessedMessages (DB-level idempotency) ──────────────────────────────────

internal sealed class ProcessedMessageConfiguration : IEntityTypeConfiguration<ProcessedMessage>
{
    public void Configure(EntityTypeBuilder<ProcessedMessage> builder)
    {
        builder.ToTable("processed_messages");
        builder.HasKey(m => new { m.ConsumerGroup, m.EventId });
        builder.Property(m => m.ConsumerGroup).HasColumnName("consumer_group").HasMaxLength(100);
        builder.Property(m => m.EventId).HasColumnName("event_id");
        builder.Property(m => m.ProcessedAt).HasColumnName("processed_at");

        // Partial index: fast dedup lookups — auto-cleaned via TTL in background job
        builder.HasIndex(m => m.ProcessedAt).HasDatabaseName("ix_processed_messages_at");
    }
}
