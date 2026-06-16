using Dapper;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace KafkaDotnet.Infrastructure.BackgroundJobs;

/// <summary>
/// Detects orphaned inventory reservations and releases them.
///
/// An orphaned reservation is one where:
///   - reserved_at > OrphanThreshold ago (default 1 hour)
///   - released_at IS NULL
///   - No corresponding order row (order was deleted) OR order status = Cancelled
///
/// This handles the case where a pod crash leaves inventory_reservations rows
/// that were never released by the saga (OrderCancelled or OrderConfirmed consumers).
///
/// Release action:
///   1. Mark reservation released_at = NOW()
///   2. Return quantity to inventory (ADD back)
///   3. Log warning so the team can investigate what caused the orphan
///
/// Runs every 5 minutes. Safe to run on multiple pods — uses FOR UPDATE SKIP LOCKED.
/// </summary>
public sealed class InventoryReconciliationJob(
    IServiceScopeFactory scopeFactory,
    ILogger<InventoryReconciliationJob> logger
) : BackgroundService
{
    private static readonly TimeSpan CheckInterval  = TimeSpan.FromMinutes(5);
    private static readonly TimeSpan OrphanThreshold = TimeSpan.FromHours(1);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        // Stagger startup — don't race with the main consumer on boot
        await Task.Delay(TimeSpan.FromSeconds(30), stoppingToken);
        logger.LogInformation("InventoryReconciliationJob started");

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await ReconcileAsync(stoppingToken);
            }
            catch (OperationCanceledException) { break; }
            catch (Exception ex)
            {
                logger.LogError(ex, "InventoryReconciliationJob error");
            }

            await Task.Delay(CheckInterval, stoppingToken);
        }
    }

    private async Task ReconcileAsync(CancellationToken ct)
    {
        await using var scope  = scopeFactory.CreateAsyncScope();
        var dataSource         = scope.ServiceProvider.GetRequiredService<NpgsqlDataSource>();
        await using var conn   = await dataSource.OpenConnectionAsync(ct);

        var cutoff = DateTime.UtcNow - OrphanThreshold;

        // Find orphaned reservations: old + unreleased + (no order OR order is cancelled)
        const string orphanSql = """
            SELECT ir.id, ir.order_id AS OrderId, ir.product_id AS ProductId, ir.quantity
            FROM inventory_reservations ir
            LEFT JOIN orders o ON o.id::text = ir.order_id
            WHERE ir.released_at IS NULL
              AND ir.reserved_at < @Cutoff
              AND (o.id IS NULL OR o.status = 'Cancelled')
            FOR UPDATE SKIP LOCKED
            LIMIT 100
        """;

        await using var tx = await conn.BeginTransactionAsync(ct);

        try
        {
            var orphans = (await conn.QueryAsync<OrphanRow>(orphanSql, new { Cutoff = cutoff }, tx))
                .ToList();

            if (orphans.Count == 0)
            {
                await tx.RollbackAsync(ct);
                return;
            }

            logger.LogWarning(
                "Found {Count} orphaned inventory reservations older than {Threshold}. Releasing.",
                orphans.Count, OrphanThreshold);

            foreach (var orphan in orphans)
            {
                // Return quantity to inventory
                await conn.ExecuteAsync(
                    """
                    UPDATE inventory
                    SET quantity   = quantity + @Quantity,
                        updated_at = NOW()
                    WHERE product_id = @ProductId
                    """,
                    new { orphan.Quantity, orphan.ProductId },
                    transaction: tx);

                // Mark reservation released
                await conn.ExecuteAsync(
                    "UPDATE inventory_reservations SET released_at = NOW() WHERE id = @Id",
                    new { orphan.Id },
                    transaction: tx);

                logger.LogWarning(
                    "Released orphaned reservation: orderId={OrderId} productId={ProductId} qty={Qty}",
                    orphan.OrderId, orphan.ProductId, orphan.Quantity);
            }

            await tx.CommitAsync(ct);

            logger.LogInformation(
                "Reconciliation complete — released {Count} orphaned reservations",
                orphans.Count);
        }
        catch
        {
            await tx.RollbackAsync(ct);
            throw;
        }
    }

    private sealed record OrphanRow(Guid Id, string OrderId, string ProductId, int Quantity);
}
