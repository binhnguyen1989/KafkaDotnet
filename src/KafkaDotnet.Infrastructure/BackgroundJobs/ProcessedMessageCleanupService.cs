using Dapper;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace KafkaDotnet.Infrastructure.BackgroundJobs;

/// <summary>
/// Purges processed_messages rows older than 7 days.
/// Runs every hour. Without this the table grows forever and the PRIMARY KEY
/// index degrades query performance on the idempotency hot-path.
/// </summary>
public sealed class ProcessedMessageCleanupService(
    IServiceScopeFactory scopeFactory,
    ILogger<ProcessedMessageCleanupService> logger
) : BackgroundService
{
    private static readonly TimeSpan Interval  = TimeSpan.FromHours(1);
    private static readonly TimeSpan Retention = TimeSpan.FromDays(7);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        logger.LogInformation("ProcessedMessage cleanup service started (retention={Days}d)", Retention.TotalDays);

        while (!stoppingToken.IsCancellationRequested)
        {
            await Task.Delay(Interval, stoppingToken);

            try
            {
                await PurgeAsync(stoppingToken);
            }
            catch (OperationCanceledException) { break; }
            catch (Exception ex)
            {
                logger.LogError(ex, "Error during processed_messages cleanup");
            }
        }
    }

    private async Task PurgeAsync(CancellationToken ct)
    {
        await using var scope      = scopeFactory.CreateAsyncScope();
        var dataSource             = scope.ServiceProvider.GetRequiredService<NpgsqlDataSource>();
        await using var conn       = await dataSource.OpenConnectionAsync(ct);

        var cutoff  = DateTime.UtcNow - Retention;
        var deleted = await conn.ExecuteAsync(
            "DELETE FROM processed_messages WHERE processed_at < @Cutoff",
            new { Cutoff = cutoff });

        if (deleted > 0)
            logger.LogInformation("Purged {Count} processed_messages rows older than {Cutoff:O}", deleted, cutoff);
    }
}
