using KafkaDotnet.Domain.Payments.Aggregates;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Metadata.Builders;

namespace KafkaDotnet.Infrastructure.Persistence.Configurations;

internal sealed class PaymentConfiguration : IEntityTypeConfiguration<Payment>
{
    public void Configure(EntityTypeBuilder<Payment> builder)
    {
        builder.ToTable("payments");

        builder.HasKey(p => p.Id);
        builder.Property(p => p.Id)
            .HasConversion(id => id.Value, v => new PaymentId(v))
            .HasColumnName("id");

        builder.Property(p => p.OrderId)    .HasColumnName("order_id")    .IsRequired();
        builder.Property(p => p.CustomerId) .HasColumnName("customer_id") .IsRequired();
        builder.Property(p => p.Amount)     .HasColumnName("amount")      .HasColumnType("numeric(18,2)");
        builder.Property(p => p.Currency)   .HasColumnName("currency")    .HasMaxLength(3);
        builder.Property(p => p.Status)     .HasColumnName("status")      .HasConversion<string>();
        builder.Property(p => p.GatewayReference).HasColumnName("gateway_reference");
        builder.Property(p => p.FailureReason)   .HasColumnName("failure_reason");
        builder.Property(p => p.FailureCode)     .HasColumnName("failure_code");
        builder.Property(p => p.AttemptCount)    .HasColumnName("attempt_count");
        builder.Property(p => p.CreatedAt)       .HasColumnName("created_at");
        builder.Property(p => p.UpdatedAt)       .HasColumnName("updated_at");
        builder.Property(p => p.Version)         .HasColumnName("version").IsConcurrencyToken();

        // PaymentMethod as owned value object
        builder.OwnsOne(p => p.Method, m =>
        {
            m.Property(x => x.Type)        .HasColumnName("method_type")  .HasMaxLength(50);
            m.Property(x => x.Last4)       .HasColumnName("method_last4") .HasMaxLength(4);
            m.Property(x => x.ExpiryMonth) .HasColumnName("method_expiry_month").HasMaxLength(2);
            m.Property(x => x.ExpiryYear)  .HasColumnName("method_expiry_year") .HasMaxLength(4);
            m.Property(x => x.Token)       .HasColumnName("method_token");
        });

        builder.HasIndex(p => p.OrderId)    .HasDatabaseName("ix_payments_order_id");
        builder.HasIndex(p => p.CustomerId) .HasDatabaseName("ix_payments_customer_id");
        builder.HasIndex(p => p.Status)     .HasDatabaseName("ix_payments_status");
    }
}
