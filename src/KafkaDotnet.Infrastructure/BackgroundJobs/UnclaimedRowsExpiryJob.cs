using Dapper;
using KafkaDotnet.Infrastructure.Kafka.Metrics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace KafkaDotnet.Infrastructure.BackgroundJobs;

/// <summary>
/// Resets claimed_at on outbox rows that have been claimed but not processed.
///
/// Root cause of the "unavailability of ordered products" symptom:
///   1. OutboxRelayService claims a row (sets claimed_at)
///   2. Pod crashes before ProduceAsync completes
///   3. Row stays claimed forever — no other pod picks it up
///   4. InventoryReserved event is never published
///   5. PaymentService never charges the customer
///   6. InventoryService never releases or confirms the reservation
///   7. Product shows as unavailable indefinitely
///
/// Fix: any row where claimed_at is older than ClaimExpiryMinutes (default 5)
/// is considered abandoned. Reset claimed_at = NULL so the relay picks it up again.
///
/// Runs every 30 seconds. Resets are idempotent — duplicate relay produce is
/// handled by consumer-side idempotency (processed_messages table).
/// </summary>
public sealed class UnclaimedRowsExpiryJob(
    IServiceScopeFactory scopeFactory,
    KafkaMetrics metrics,
    ILogger<UnclaimedRowsExpiryJob> logger
) : BackgroundService
{
    private static readonly TimeSpan CheckInterval   = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan ClaimExpiry     = TimeSpan.FromMinutes(5);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        logger.LogInformation(
            "UnclaimedRowsExpiryJob started — claim expiry={Expiry}",
            ClaimExpiry);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await ExpireClaimedRowsAsync(stoppingToken);
            }
            catch (OperationCanceledException) { break; }
            catch (Exception ex)
            {
                logger.LogError(ex, "UnclaimedRowsExpiryJob error");
            }

            await Task.Delay(CheckInterval, stoppingToken);
        }
    }

    private async Task ExpireClaimedRowsAsync(CancellationToken ct)
    {
        await using var scope      = scopeFactory.CreateAsyncScope();
        var dataSource             = scope.ServiceProvider.GetRequiredService<NpgsqlDataSource>();
        await using var conn       = await dataSource.OpenConnectionAsync(ct);

        var cutoff = DateTime.UtcNow - ClaimExpiry;

        // Count stale rows first for the metric gauge
        var staleCount = await conn.ExecuteScalarAsync<int>(
            "SELECT COUNT(*) FROM outbox_messages WHERE claimed_at IS NOT NULL AND claimed_at < @Cutoff AND processed_at IS NULL",
            new { Cutoff = cutoff });

        metrics.SetStaleClaimed(staleCount);

        if (staleCount == 0) return;

        // Reset claimed_at — relay will pick these up on next cycle
        var reset = await conn.ExecuteAsync(
            """
            UPDATE outbox_messages
            SET claimed_at  = NULL,
                error       = COALESCE(error, '') || ' [reclaimed after pod crash]'
            WHERE claimed_at IS NOT NULL
              AND claimed_at  < @Cutoff
              AND processed_at IS NULL
            """,
            new { Cutoff = cutoff });

        logger.LogWarning(
            "Reclaimed {Count} stuck outbox rows (claimed > {Expiry} ago). " +
            "This indicates relay pod crashes or very slow broker responses.",
            reset, ClaimExpiry);
    }
}
