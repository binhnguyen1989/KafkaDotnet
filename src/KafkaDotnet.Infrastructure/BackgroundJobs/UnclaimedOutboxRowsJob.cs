using Dapper;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace KafkaDotnet.Infrastructure.BackgroundJobs;

/// <summary>
/// Resets outbox rows whose claimed_at has expired without being processed.
///
/// This happens when a relay pod claims a batch but crashes before producing
/// or marking the rows done. Without this job, those rows are stuck in the
/// claimed state and no other pod will pick them up (SKIP LOCKED skips them).
///
/// Runs every 30 seconds. Claim expiry = 5 minutes (well above the
/// MaxPollIntervalMs of 300s and typical produce latency).
/// </summary>
public sealed class UnclaimedOutboxRowsJob(
    IServiceScopeFactory scopeFactory,
    ILogger<UnclaimedOutboxRowsJob> logger
) : BackgroundService
{
    private static readonly TimeSpan Interval     = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan ClaimExpiry  = TimeSpan.FromMinutes(5);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        logger.LogInformation("UnclaimedOutboxRowsJob started (expiry={Expiry})", ClaimExpiry);

        while (!stoppingToken.IsCancellationRequested)
        {
            await Task.Delay(Interval, stoppingToken);
            try { await UnclaimExpiredAsync(stoppingToken); }
            catch (OperationCanceledException) { break; }
            catch (Exception ex) { logger.LogError(ex, "Unclaim job error"); }
        }
    }

    private async Task UnclaimExpiredAsync(CancellationToken ct)
    {
        await using var scope      = scopeFactory.CreateAsyncScope();
        var dataSource             = scope.ServiceProvider.GetRequiredService<NpgsqlDataSource>();
        await using var conn       = await dataSource.OpenConnectionAsync(ct);

        var cutoff  = DateTime.UtcNow - ClaimExpiry;
        var reset   = await conn.ExecuteAsync(
            """
            UPDATE outbox_messages
            SET claimed_at = NULL
            WHERE claimed_at < @Cutoff
              AND processed_at IS NULL
            """,
            new { Cutoff = cutoff });

        if (reset > 0)
            logger.LogWarning(
                "Reset {Count} stale claimed outbox rows (claimed before {Cutoff:O}). " +
                "This indicates a relay pod crashed mid-batch.",
                reset, cutoff);
    }
}
