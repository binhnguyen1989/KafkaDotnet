using StackExchange.Redis;
using System.Text.Json;

namespace KafkaDotnet.Infrastructure.Kafka.Topics;

/// <summary>
/// Tracks the partition-count migration state for a topic in Redis.
///
/// The state machine:
///
///   None ──► DualWrite ──► Draining ──► Complete
///               │                          │
///               └── pod restart safe ──────┘
///               (state persists in Redis across restarts)
///
///   None      → topic is at the desired partition count, no migration active
///   DualWrite → producer writes to BOTH old topic and new topic (shadow topic)
///               consumers still read from old topic
///               runs for a configurable window (default 10 min) to let in-flight
///               messages finish processing on the old topic
///   Draining  → producer writes ONLY to new topic
///               consumers read from BOTH old (draining) and new (active)
///               old topic consumer offsets approach end → Draining window closes
///   Complete  → consumers read only from new topic, old topic is scheduled for deletion
///
/// Redis key: "kafka:partition-migration:{topic}"
/// Value:     JSON serialized MigrationRecord
/// </summary>
public sealed class PartitionMigrationState(IConnectionMultiplexer redis)
{
    private static readonly TimeSpan KeyTtl = TimeSpan.FromDays(7);
    private readonly IDatabase _db = redis.GetDatabase();

    public async Task<MigrationRecord?> GetAsync(string topic)
    {
        var val = await _db.StringGetAsync(MigrationKey(topic));
        return val.IsNullOrEmpty
            ? null
            : JsonSerializer.Deserialize<MigrationRecord>(val!);
    }

    public async Task SetAsync(string topic, MigrationRecord record) =>
        await _db.StringSetAsync(
            MigrationKey(topic),
            JsonSerializer.Serialize(record),
            KeyTtl);

    public async Task ClearAsync(string topic) =>
        await _db.KeyDeleteAsync(MigrationKey(topic));

    public async Task<List<MigrationRecord>> GetAllActiveAsync()
    {
        var server  = redis.GetServer(redis.GetEndPoints().First());
        var keys    = server.Keys(pattern: "kafka:partition-migration:*").ToList();
        var records = new List<MigrationRecord>();

        foreach (var key in keys)
        {
            var val = await _db.StringGetAsync(key);
            if (!val.IsNullOrEmpty)
            {
                var r = JsonSerializer.Deserialize<MigrationRecord>(val!);
                if (r is not null) records.Add(r);
            }
        }

        return records;
    }

    private static string MigrationKey(string topic) => $"kafka:partition-migration:{topic}";
}

// ── State machine records ──────────────────────────────────────────────────────

public sealed record MigrationRecord(
    string Topic,
    string ShadowTopic,
    int    OldPartitions,
    int    NewPartitions,
    MigrationPhase Phase,
    DateTime StartedAt,
    DateTime? PhaseEnteredAt,
    string? InitiatedBy   // hostname of the pod that started the migration
);

public enum MigrationPhase
{
    DualWrite,   // producer → old + shadow; consumers → old only
    Draining,    // producer → shadow only;  consumers → old (draining) + shadow
    Complete     // producer → shadow (now canonical); consumers → shadow only
}
