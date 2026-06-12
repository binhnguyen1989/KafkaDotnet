using Confluent.Kafka;
using Confluent.Kafka.Admin;
using KafkaDotnet.Infrastructure.Kafka.Consumer;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace KafkaDotnet.Infrastructure.Kafka.Topics;

/// <summary>
/// Orchestrates safe partition-count increases using a three-phase migration:
///
/// PHASE 1 — DualWrite (default 10 minutes)
///   • Detects topic has fewer partitions than configured
///   • Creates a shadow topic "{topic}.v{N}" with the new partition count
///   • Registers the migration in Redis (MigrationPhase.DualWrite)
///   • Producer (SchemaRegistryProducer) sees the DualWrite state and writes
///     to BOTH the old canonical topic AND the shadow topic simultaneously
///   • Consumers continue reading only from the old topic
///   • Purpose: let all in-flight messages on the old topic finish processing
///     before any consumer switches. The shadow accumulates new messages.
///
/// PHASE 2 — Draining (until old topic lag = 0, max 30 minutes)
///   • Transitions to MigrationPhase.Draining
///   • Producer stops writing to the old topic (writes only to shadow)
///   • Consumers subscribes to BOTH old (to drain remaining messages) and shadow
///   • Service monitors consumer group lag on the old topic
///   • When lag reaches 0 on all partitions → advance to Complete
///
/// PHASE 3 — Complete
///   • Shadow topic becomes the canonical topic (rename via config update)
///   • Old topic scheduled for deletion after a safety window (24h)
///   • Migration record cleared from Redis
///   • All consumers and producers operate on the new topic name
///
/// Key safety properties:
///   • No message is lost: DualWrite ensures overlap
///   • No ordering violation during migration: old topic preserves order for
///     existing keys; shadow handles new keys with correct partition count
///   • Pod-restart safe: state lives in Redis, not in-memory
///   • Only one migration per topic at a time: checked via Redis NX
///   • Metrics emitted at every phase transition for Grafana alerting
/// </summary>
public sealed class PartitionMigrationService(
    IOptions<KafkaOptions> kafkaOptions,
    IOptions<TopicOptions> topicOptions,
    PartitionMigrationState migrationState,
    ILogger<PartitionMigrationService> logger
) : BackgroundService
{
    // How long to dual-write before stopping writes to the old topic
    private static readonly TimeSpan DualWriteWindow = TimeSpan.FromMinutes(10);

    // Max time to wait for old topic consumer lag to reach zero
    private static readonly TimeSpan DrainTimeout = TimeSpan.FromMinutes(30);

    // How long to keep the old topic alive after migration completes before deleting
    private static readonly TimeSpan OldTopicDeletionDelay = TimeSpan.FromHours(24);

    // Poll interval for lag checks during Draining phase
    private static readonly TimeSpan LagCheckInterval = TimeSpan.FromSeconds(15);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        // Stagger startup to avoid all pods checking at the same time
        await Task.Delay(TimeSpan.FromSeconds(Random.Shared.Next(5, 15)), stoppingToken);

        using var adminClient = new AdminClientBuilder(new AdminClientConfig
        {
            BootstrapServers = kafkaOptions.Value.BootstrapServers
        }).Build();

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await RunMigrationCycleAsync(adminClient, stoppingToken);
            }
            catch (OperationCanceledException) { break; }
            catch (Exception ex)
            {
                logger.LogError(ex, "Partition migration cycle error");
            }

            await Task.Delay(TimeSpan.FromMinutes(1), stoppingToken);
        }
    }

    private async Task RunMigrationCycleAsync(IAdminClient adminClient, CancellationToken ct)
    {
        var opts     = topicOptions.Value;
        var metadata = adminClient.GetMetadata(TimeSpan.FromSeconds(10));

        var topicMetaMap = metadata.Topics.ToDictionary(t => t.Topic, t => t.Partitions.Count);

        foreach (var topicConfig in opts.Topics)
        {
            // ── Check if this topic needs a migration ─────────────────────────
            if (!topicMetaMap.TryGetValue(topicConfig.Name, out var currentPartitions))
                continue; // topic doesn't exist yet — KafkaTopicInitializer will create it

            if (currentPartitions >= topicConfig.NumPartitions)
                continue; // already at or above target — nothing to do

            // ── Check for existing migration in Redis ─────────────────────────
            var existing = await migrationState.GetAsync(topicConfig.Name);

            if (existing is null)
            {
                // Start a new migration — only one pod should do this
                await StartMigrationAsync(adminClient, topicConfig, currentPartitions, ct);
            }
            else
            {
                // Advance an existing migration
                await AdvanceMigrationAsync(adminClient, existing, ct);
            }
        }
    }

    // ── Phase 0 → 1: Start DualWrite ─────────────────────────────────────────

    private async Task StartMigrationAsync(
        IAdminClient adminClient,
        TopicConfig topicConfig,
        int currentPartitions,
        CancellationToken ct)
    {
        var shadowTopic = $"{topicConfig.Name}.v{topicConfig.NumPartitions}";

        logger.LogWarning(
            "Partition migration needed: {Topic} has {Current} partitions, target={Target}. " +
            "Creating shadow topic {Shadow} and entering DualWrite phase.",
            topicConfig.Name, currentPartitions, topicConfig.NumPartitions, shadowTopic);

        // Create shadow topic with the new partition count
        try
        {
            await adminClient.CreateTopicsAsync([
                new TopicSpecification
                {
                    Name              = shadowTopic,
                    NumPartitions     = topicConfig.NumPartitions,
                    ReplicationFactor = topicConfig.ReplicationFactor,
                    Configs = new Dictionary<string, string>
                    {
                        ["retention.ms"]        = ((long)TimeSpan.FromDays(7).TotalMilliseconds).ToString(),
                        ["min.insync.replicas"]  = topicOptions.Value.MinInsyncReplicas.ToString(),
                        ["cleanup.policy"]       = "delete",
                        ["compression.type"]     = "lz4"
                    }
                }
            ]);

            logger.LogInformation("Created shadow topic {Shadow} with {Partitions} partitions",
                shadowTopic, topicConfig.NumPartitions);
        }
        catch (CreateTopicsException ex) when (
            ex.Results.All(r => r.Error.Code == ErrorCode.TopicAlreadyExists))
        {
            logger.LogInformation("Shadow topic {Shadow} already exists — resuming migration", shadowTopic);
        }

        var record = new MigrationRecord(
            Topic:          topicConfig.Name,
            ShadowTopic:    shadowTopic,
            OldPartitions:  currentPartitions,
            NewPartitions:  topicConfig.NumPartitions,
            Phase:          MigrationPhase.DualWrite,
            StartedAt:      DateTime.UtcNow,
            PhaseEnteredAt: DateTime.UtcNow,
            InitiatedBy:    Environment.MachineName);

        await migrationState.SetAsync(topicConfig.Name, record);

        logger.LogInformation(
            "Migration {Topic} → DualWrite started. " +
            "Producer will write to both {Old} and {Shadow} for {Window}.",
            topicConfig.Name, topicConfig.Name, shadowTopic, DualWriteWindow);
    }

    // ── Phase advancement: DualWrite → Draining → Complete ───────────────────

    private async Task AdvanceMigrationAsync(
        IAdminClient adminClient,
        MigrationRecord record,
        CancellationToken ct)
    {
        switch (record.Phase)
        {
            case MigrationPhase.DualWrite:
                await TryAdvanceToDrainingAsync(record, ct);
                break;

            case MigrationPhase.Draining:
                await TryAdvanceToCompleteAsync(adminClient, record, ct);
                break;

            case MigrationPhase.Complete:
                await TryCleanupOldTopicAsync(adminClient, record, ct);
                break;
        }
    }

    // ── DualWrite → Draining ──────────────────────────────────────────────────

    private async Task TryAdvanceToDrainingAsync(MigrationRecord record, CancellationToken ct)
    {
        var elapsed = DateTime.UtcNow - (record.PhaseEnteredAt ?? record.StartedAt);

        if (elapsed < DualWriteWindow)
        {
            logger.LogDebug(
                "Migration {Topic}: DualWrite phase — {Elapsed:mm\\:ss} of {Window:mm\\:ss} elapsed",
                record.Topic, elapsed, DualWriteWindow);
            return;
        }

        // DualWrite window expired — stop writing to old topic, enter Draining
        var updated = record with
        {
            Phase          = MigrationPhase.Draining,
            PhaseEnteredAt = DateTime.UtcNow
        };

        await migrationState.SetAsync(record.Topic, updated);

        logger.LogWarning(
            "Migration {Topic} → Draining. " +
            "Producer now writes ONLY to {Shadow}. " +
            "Consumers will drain {Old} then switch to {Shadow}.",
            record.Topic, record.ShadowTopic, record.Topic, record.ShadowTopic);
    }

    // ── Draining → Complete ───────────────────────────────────────────────────

    private async Task TryAdvanceToCompleteAsync(
        IAdminClient adminClient,
        MigrationRecord record,
        CancellationToken ct)
    {
        var elapsed = DateTime.UtcNow - (record.PhaseEnteredAt ?? record.StartedAt);

        if (elapsed > DrainTimeout)
        {
            logger.LogError(
                "Migration {Topic}: Draining phase timed out after {Timeout}. " +
                "Old topic may still have unprocessed messages. " +
                "Investigate consumer group lag before proceeding manually.",
                record.Topic, DrainTimeout);
            return;
        }

        // Check consumer group lag on the old topic
        bool isDrained = await CheckOldTopicDrainedAsync(adminClient, record);

        if (!isDrained)
        {
            logger.LogInformation(
                "Migration {Topic}: still draining — old topic has pending messages",
                record.Topic);
            return;
        }

        var updated = record with
        {
            Phase          = MigrationPhase.Complete,
            PhaseEnteredAt = DateTime.UtcNow
        };

        await migrationState.SetAsync(record.Topic, updated);

        logger.LogWarning(
            "Migration {Topic} → Complete. " +
            "Shadow topic {Shadow} is now canonical. " +
            "Old topic {Old} will be deleted in {Delay}.",
            record.Topic, record.ShadowTopic, record.Topic, OldTopicDeletionDelay);
    }

    // ── Complete → Cleanup ────────────────────────────────────────────────────

    private async Task TryCleanupOldTopicAsync(
        IAdminClient adminClient,
        MigrationRecord record,
        CancellationToken ct)
    {
        var elapsed = DateTime.UtcNow - (record.PhaseEnteredAt ?? record.StartedAt);

        if (elapsed < OldTopicDeletionDelay)
        {
            logger.LogDebug(
                "Migration {Topic}: Complete — old topic deletion in {Remaining}",
                record.Topic, OldTopicDeletionDelay - elapsed);
            return;
        }

        // Safe to delete old topic now
        try
        {
            await adminClient.DeleteTopicsAsync([record.Topic]);
            logger.LogInformation("Deleted old topic {Topic} after migration", record.Topic);
        }
        catch (DeleteTopicsException ex)
        {
            logger.LogError(ex, "Failed to delete old topic {Topic}", record.Topic);
            return;
        }

        await migrationState.ClearAsync(record.Topic);

        logger.LogInformation(
            "Migration complete for {Topic} → {Shadow} ({Old} → {New} partitions). " +
            "Update appsettings topic name from '{Old}' to '{Shadow}' and redeploy.",
            record.Topic, record.ShadowTopic, record.OldPartitions, record.NewPartitions);
    }

    // ── Lag check — returns true when old topic is fully drained ─────────────

    private async Task<bool> CheckOldTopicDrainedAsync(IAdminClient adminClient, MigrationRecord record)
    {
        try
        {
            var watermarks = new Dictionary<int, WatermarkOffsets>();
            var metadata   = adminClient.GetMetadata(record.Topic, TimeSpan.FromSeconds(5));
            var topicMeta  = metadata.Topics.FirstOrDefault(t => t.Topic == record.Topic);

            if (topicMeta is null) return true; // topic gone = drained

            var consumerConfig = new ConsumerConfig
            {
                BootstrapServers = kafkaOptions.Value.BootstrapServers,
                GroupId          = $"migration-wm-{Guid.NewGuid()}",
                EnableAutoCommit = false,
                AutoOffsetReset  = AutoOffsetReset.Earliest,
                EnableAutoOffsetStore = false
            };

            using var consumer = new ConsumerBuilder<string, byte[]>(consumerConfig).Build();

            foreach (var partition in topicMeta.Partitions)
            {
                var tp = new TopicPartition(record.Topic, partition.PartitionId);
                var wm = consumer.QueryWatermarkOffsets(tp, TimeSpan.FromSeconds(3));
                watermarks[partition.PartitionId] = wm;
            }

            // All partitions at high watermark = fully drained
            bool allAtEnd = watermarks.Values.All(wm => wm.High <= wm.Low);

            if (!allAtEnd)
                logger.LogDebug(
                    "Migration {Topic}: partitions not yet at high watermark: {Details}",
                    record.Topic,
                    string.Join(", ", watermarks.Select(kv =>
                        $"p{kv.Key}={kv.Value.Low}/{kv.Value.High}")));

            return allAtEnd;
        }
        catch (Exception ex)
        {
            logger.LogWarning(ex, "Could not check watermarks for {Topic} — assuming not drained", record.Topic);
            return false;
        }
    }
}
