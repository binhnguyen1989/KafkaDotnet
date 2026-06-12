using Dapper;
using KafkaDotnet.SharedKernel.Abstractions;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace KafkaDotnet.Infrastructure.Idempotency;

/// <summary>
/// Writes a (consumer_group, event_id) row inside the SAME database transaction
/// as the business write. If the row already exists (duplicate message), the
/// unique constraint fires and the entire transaction rolls back — guaranteeing
/// exactly-once processing at the database level with no dual-write risk.
///
/// Usage pattern:
///   await using var tx = await connection.BeginTransactionAsync();
///   bool isNew = await idempotency.TryMarkProcessedAsync(group, eventId, tx, ct);
///   if (!isNew) { await tx.RollbackAsync(); return; }
///   // ... business writes ...
///   await tx.CommitAsync();
///   consumer.Commit();   // only now commit the Kafka offset
/// </summary>
public sealed class DbIdempotencyService(
    NpgsqlDataSource dataSource,
    ILogger<DbIdempotencyService> logger
) : IIdempotencyService
{
    /// <summary>
    /// Standalone version (no external TX) — uses Redis-style NX insert.
    /// Returns true if the event is new. Returns false (skip) if duplicate.
    /// </summary>
    public async Task<bool> TryMarkProcessedAsync(
        string consumerGroup,
        Guid eventId,
        CancellationToken ct = default)
    {
        await using var conn = await dataSource.OpenConnectionAsync(ct);
        return await TryMarkProcessedAsync(consumerGroup, eventId, conn, transaction: null, ct);
    }

    /// <summary>
    /// Transactional version — participates in the caller's open transaction.
    /// This is the RECOMMENDED overload for financial/inventory operations.
    /// </summary>
    public async Task<bool> TryMarkProcessedAsync(
        string consumerGroup,
        Guid eventId,
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        CancellationToken ct = default)
    {
        try
        {
            const string sql = """
                INSERT INTO processed_messages (consumer_group, event_id, processed_at)
                VALUES (@ConsumerGroup, @EventId, @ProcessedAt)
                ON CONFLICT (consumer_group, event_id) DO NOTHING
                RETURNING event_id
            """;

            var result = await connection.ExecuteScalarAsync<Guid?>(
                sql,
                new { ConsumerGroup = consumerGroup, EventId = eventId, ProcessedAt = DateTime.UtcNow },
                transaction);

            if (result is null)
            {
                logger.LogWarning(
                    "Duplicate message detected — skipping. Group={Group} EventId={EventId}",
                    consumerGroup, eventId);
                return false;
            }

            return true;
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Idempotency check failed for EventId={EventId}", eventId);
            throw;
        }
    }
}

/// <summary>
/// Redis-backed idempotency — fast path for high-throughput read-model projections.
/// Not transactional with the DB, but sufficient when the downstream write is idempotent
/// (e.g. upsert, absolute value set).
/// </summary>
public sealed class RedisIdempotencyService(
    StackExchange.Redis.IConnectionMultiplexer redis,
    ILogger<RedisIdempotencyService> logger
) : IIdempotencyService
{
    private static readonly TimeSpan Ttl = TimeSpan.FromHours(24);

    public async Task<bool> TryMarkProcessedAsync(
        string consumerGroup,
        Guid eventId,
        CancellationToken ct = default)
    {
        var db = redis.GetDatabase();
        var key = $"idem:{consumerGroup}:{eventId}";

        bool isNew = await db.StringSetAsync(key, "1", Ttl, StackExchange.Redis.When.NotExists);

        if (!isNew)
            logger.LogWarning(
                "Duplicate message (Redis) — skipping. Group={Group} EventId={EventId}",
                consumerGroup, eventId);

        return isNew;
    }
}
