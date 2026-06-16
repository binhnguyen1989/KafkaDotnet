using System.Diagnostics;
using System.Text.Json;
using Confluent.Kafka;
using Dapper;
using KafkaDotnet.Contracts.Events;
using KafkaDotnet.Infrastructure.Kafka.Consumer;
using KafkaDotnet.Infrastructure.Kafka.Metrics;
using KafkaDotnet.SharedKernel.Abstractions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Npgsql;

namespace KafkaDotnet.Infrastructure.Kafka.Outbox;

/// <summary>
/// Outbox relay — three key performance improvements over the original:
///
/// 1. ADAPTIVE POLLING
///    When the batch is full (BatchSize messages), we poll again immediately
///    without the 500ms delay. The delay is only applied when the batch was empty
///    or partial — meaning the outbox has been drained. This removes up to 500ms
///    of artificial latency on every burst.
///
/// 2. PARALLEL PRODUCES WITHIN A BATCH
///    ProduceAsync calls within a batch are fanned out in parallel using
///    Task.WhenAll with a concurrency cap (MaxParallelProduces = 20).
///    Each broker round-trip (~5ms) was previously serialised; now 20 messages
///    are in-flight simultaneously. Throughput scales with broker parallelism.
///
/// 3. LOCK → PRODUCE SEPARATION
///    The original held a FOR UPDATE SKIP LOCKED transaction open during all
///    ProduceAsync calls. A slow broker or Schema Registry timeout would hold
///    DB row locks for seconds, blocking other relay pods.
///    Fix: claim rows (UPDATE claimed_at) in a short TX, then produce outside
///    any transaction, then mark processed in a separate short TX.
///    Row locks are held for microseconds, not seconds.
///
/// 4. METRICS WIRED
///    OutboxPendingCount gauge, RelayLatencyMs histogram, and error counters
///    are now recorded on every cycle so Grafana shows real lag.
/// </summary>
public sealed class OutboxRelayService(
    IServiceScopeFactory scopeFactory,
    IOptions<KafkaOptions> kafkaOptions,
    KafkaMetrics metrics,
    ILogger<OutboxRelayService> logger
) : BackgroundService
{
    private const int BatchSize          = 100;
    private const int IdleDelayMs        = 500;   // delay only when outbox is empty
    private const int MaxParallelProduces = 20;    // max concurrent ProduceAsync per batch
    private const int MaxRetries         = 5;

    private static readonly Dictionary<string, Type> EventTypeMap = new()
    {
        ["orders.created"]               = typeof(OrderCreatedIntegrationEvent),
        ["orders.cancelled"]             = typeof(OrderCancelledIntegrationEvent),
        ["orders.confirmed"]             = typeof(OrderConfirmedIntegrationEvent),
        ["inventory.reserved"]           = typeof(InventoryReservedIntegrationEvent),
        ["inventory.reservation-failed"] = typeof(InventoryReservationFailedIntegrationEvent),
        ["payment.authorised"]           = typeof(PaymentAuthorisedIntegrationEvent),
        ["payment.captured"]             = typeof(PaymentCapturedIntegrationEvent),
        ["payment.failed"]               = typeof(PaymentFailedIntegrationEvent),
        ["payment.refund-requested"]     = typeof(PaymentRefundRequestedIntegrationEvent),
        ["payment.refunded"]             = typeof(PaymentRefundedIntegrationEvent),
    };

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        logger.LogInformation("Outbox relay started (batch={Batch}, parallel={Parallel})",
            BatchSize, MaxParallelProduces);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                int relayed = await RelayBatchAsync(stoppingToken);

                // ADAPTIVE POLLING: only wait when outbox was empty or partially drained.
                // If batch was full, there are likely more rows — poll immediately.
                if (relayed < BatchSize)
                    await Task.Delay(IdleDelayMs, stoppingToken);
            }
            catch (OperationCanceledException) { break; }
            catch (Exception ex)
            {
                metrics.OutboxRelayErrors.Add(1);
                logger.LogError(ex, "Outbox relay cycle error");
                await Task.Delay(IdleDelayMs, stoppingToken);
            }
        }

        logger.LogInformation("Outbox relay stopped");
    }

    /// <returns>Number of messages successfully relayed in this cycle.</returns>
    private async Task<int> RelayBatchAsync(CancellationToken ct)
    {
        await using var scope     = scopeFactory.CreateAsyncScope();
        var dataSource            = scope.ServiceProvider.GetRequiredService<NpgsqlDataSource>();
        var kafkaProducer         = scope.ServiceProvider.GetRequiredService<IKafkaProducer>();

        // ── PHASE 1: Claim rows in a short TX (lock held for microseconds) ────
        // UPDATE claimed_at prevents other relay pods from picking the same rows.
        // The TX commits before any ProduceAsync calls.
        var claimedRows = await ClaimBatchAsync(dataSource, ct);

        if (claimedRows.Count == 0)
        {
            await UpdatePendingGaugeAsync(dataSource, ct);
            return 0;
        }

        logger.LogDebug("Relay batch: claimed {Count} rows", claimedRows.Count);

        // ── PHASE 2: Produce in parallel (no TX — locks already released) ─────
        var sw      = Stopwatch.StartNew();
        var results = await ProduceParallelAsync(kafkaProducer, claimedRows, ct);
        sw.Stop();

        metrics.RelayLatencyMs.Record(sw.ElapsedMilliseconds,
            new("batch_size", claimedRows.Count));

        // ── PHASE 3: Mark processed / increment retry in separate short TXs ───
        await MarkResultsAsync(dataSource, results, ct);

        int succeeded = results.Count(r => r.Success);
        metrics.OutboxRelayed.Add(succeeded);
        metrics.OutboxRelayErrors.Add(results.Count - succeeded);

        await UpdatePendingGaugeAsync(dataSource, ct);

        logger.LogDebug("Relay batch complete: {Success}/{Total} in {Ms}ms",
            succeeded, claimedRows.Count, sw.ElapsedMilliseconds);

        return succeeded;
    }

    // ── Phase 1: Claim ────────────────────────────────────────────────────────

    private static async Task<List<OutboxRow>> ClaimBatchAsync(
        NpgsqlDataSource dataSource, CancellationToken ct)
    {
        await using var conn = await dataSource.OpenConnectionAsync(ct);
        await using var tx   = await conn.BeginTransactionAsync(ct);

        // claimed_at marks rows as "in-flight" — other pods skip them via SKIP LOCKED.
        // Relay pods that crash leave claimed rows; a separate unclaimer resets them
        // after a timeout (ClaimExpiryMinutes).
        const string claimSql = """
            UPDATE outbox_messages
            SET claimed_at = NOW()
            WHERE id IN (
                SELECT id FROM outbox_messages
                WHERE processed_at   IS NULL
                  AND claimed_at     IS NULL
                  AND retry_count    < @MaxRetries
                  AND next_retry_after <= NOW()
                ORDER BY occurred_on
                LIMIT @BatchSize
                FOR UPDATE SKIP LOCKED
            )
            RETURNING id, aggregate_id AS AggregateId, event_type AS EventType,
                      payload, occurred_on AS OccurredOn, retry_count AS RetryCount
        """;

        var rows = (await conn.QueryAsync<OutboxRow>(
            claimSql, new { MaxRetries, BatchSize }, transaction: tx)).ToList();

        await tx.CommitAsync(ct);
        return rows;
    }

    // ── Phase 2: Parallel produce ─────────────────────────────────────────────

    private async Task<List<ProduceResult>> ProduceParallelAsync(
        IKafkaProducer producer,
        List<OutboxRow> rows,
        CancellationToken ct)
    {
        using var semaphore = new SemaphoreSlim(MaxParallelProduces, MaxParallelProduces);
        var resultBag       = new System.Collections.Concurrent.ConcurrentBag<ProduceResult>();

        var tasks = rows.Select(async msg =>
        {
            await semaphore.WaitAsync(ct);
            try
            {
                await ProduceViaSchemaRegistry(producer, msg, ct);
                resultBag.Add(new ProduceResult(msg.Id, Success: true, Error: null));
                metrics.MessagesProduced.Add(1,
                    new("event_type", msg.EventType));
            }
            catch (Exception ex)
            {
                logger.LogWarning(ex, "Produce failed for outbox {Id} (retry={Retry})",
                    msg.Id, msg.RetryCount);
                resultBag.Add(new ProduceResult(msg.Id, Success: false, Error: ex.Message));
                metrics.ProduceErrors.Add(1,
                    new("event_type", msg.EventType));
            }
            finally
            {
                semaphore.Release();
            }
        });

        await Task.WhenAll(tasks);
        return resultBag.ToList();
    }

    // ── Phase 3: Mark results ─────────────────────────────────────────────────

    private static async Task MarkResultsAsync(
        NpgsqlDataSource dataSource,
        List<ProduceResult> results,
        CancellationToken ct)
    {
        await using var conn = await dataSource.OpenConnectionAsync(ct);
        await using var tx   = await conn.BeginTransactionAsync(ct);

        var succeeded = results.Where(r => r.Success).Select(r => r.Id).ToList();
        var failed    = results.Where(r => !r.Success).ToList();

        if (succeeded.Count > 0)
        {
            await conn.ExecuteAsync(
                "UPDATE outbox_messages SET processed_at = @Now, claimed_at = NULL WHERE id = ANY(@Ids)",
                new { Now = DateTime.UtcNow, Ids = succeeded.ToArray() },
                transaction: tx);
        }

        foreach (var f in failed)
        {
            var err = f.Error?[..Math.Min(f.Error.Length, 500)] ?? "unknown";
            await conn.ExecuteAsync(
                """
                UPDATE outbox_messages
                SET retry_count      = retry_count + 1,
                    claimed_at       = NULL,
                    error            = @Error,
                    next_retry_after = NOW() + (INTERVAL '1 second' * POWER(2, retry_count))
                WHERE id = @Id
                """,
                new { Error = err, f.Id },
                transaction: tx);
        }

        await tx.CommitAsync(ct);
    }

    // ── Pending gauge ─────────────────────────────────────────────────────────

    private async Task UpdatePendingGaugeAsync(NpgsqlDataSource dataSource, CancellationToken ct)
    {
        try
        {
            await using var conn = await dataSource.OpenConnectionAsync(ct);
            var count = await conn.ExecuteScalarAsync<int>(
                "SELECT COUNT(*) FROM outbox_messages WHERE processed_at IS NULL AND retry_count < @MaxRetries",
                new { MaxRetries });
            metrics.SetPendingCount(count);
        }
        catch { /* non-critical — gauge update failure should not disrupt relay */ }
    }

    // ── Schema Registry produce ───────────────────────────────────────────────

    private static async Task ProduceViaSchemaRegistry(
        IKafkaProducer producer, OutboxRow msg, CancellationToken ct)
    {
        if (!EventTypeMap.TryGetValue(msg.EventType, out var concreteType))
            throw new InvalidOperationException(
                $"No EventTypeMap entry for '{msg.EventType}'. " +
                "Add it to OutboxRelayService.EventTypeMap.");

        var evt = (IIntegrationEvent?)JsonSerializer.Deserialize(msg.Payload, concreteType)
            ?? throw new InvalidOperationException($"Null deserialization for '{msg.EventType}'");

        var produceMethod = typeof(IKafkaProducer)
            .GetMethod(nameof(IKafkaProducer.ProduceAsync))!
            .MakeGenericMethod(concreteType);

        var task = (Task)produceMethod.Invoke(producer, [msg.EventType, null, evt, ct])!;
        await task;
    }

    private sealed record OutboxRow(
        Guid Id, string AggregateId, string EventType,
        string Payload, DateTime OccurredOn, int RetryCount);

    private sealed record ProduceResult(Guid Id, bool Success, string? Error);
}
