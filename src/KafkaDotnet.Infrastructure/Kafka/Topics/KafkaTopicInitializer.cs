using Confluent.Kafka;
using Confluent.Kafka.Admin;
using KafkaDotnet.Infrastructure.Kafka.Consumer;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace KafkaDotnet.Infrastructure.Kafka.Topics;

/// <summary>
/// Startup service: ensures all configured topics exist with the correct partition
/// count, RF, and topic-level configs.
///
/// ── Why not rely on auto.create.topics.enable ───────────────────────────────
/// The broker default num.partitions is 1. A topic created with 1 partition and
/// later altered to 6 BREAKS the key→partition mapping:
///
///   Before (1 partition):  murmur2("order-abc") mod 1 = 0     → partition 0
///   After  (6 partitions): murmur2("order-abc") mod 6 = 3     → partition 3
///
/// Messages for "order-abc" that were produced before the increase are still on
/// partition 0. New messages land on partition 3. Consumers see events out of
/// order. The PartitionMigrationService exists precisely to handle this safely.
///
/// ── What this service does ──────────────────────────────────────────────────
/// 1. Reads topic specs from TopicOptions (appsettings.json Kafka:TopicConfig)
/// 2. Calls AdminClient.GetMetadata to find existing topics
/// 3. Creates only missing topics — idempotent, safe on every pod restart
/// 4. Does NOT alter existing topics — that is PartitionMigrationService's job
///
/// ── Topic configs applied ───────────────────────────────────────────────────
///   retention.ms        = 7 days  (matches processed_messages cleanup TTL)
///   min.insync.replicas = 2       (produce fails if fewer than 2 ISR replicas)
///   cleanup.policy      = delete  (no log compaction — we need all events)
///   compression.type    = lz4     (good CPU/size balance)
/// </summary>
public sealed class KafkaTopicInitializer(
    IOptions<KafkaOptions> kafkaOptions,
    IOptions<TopicOptions> topicOptions,
    ILogger<KafkaTopicInitializer> logger
) : IHostedService
{
    public async Task StartAsync(CancellationToken ct)
    {
        var opts      = kafkaOptions.Value;
        var topicOpts = topicOptions.Value;

        using var adminClient = new AdminClientBuilder(new AdminClientConfig
        {
            BootstrapServers = opts.BootstrapServers
        }).Build();

        // Discover existing topics — skip creation for those already present
        var metadata = adminClient.GetMetadata(TimeSpan.FromSeconds(10));
        var existing = metadata.Topics.Select(t => t.Topic).ToHashSet(StringComparer.Ordinal);

        var toCreate = topicOpts.Topics
            .Where(t => !existing.Contains(t.Name))
            .Select(t => new TopicSpecification
            {
                Name              = t.Name,
                NumPartitions     = t.NumPartitions,
                ReplicationFactor = t.ReplicationFactor,
                Configs           = BuildTopicConfigs(topicOpts)
            })
            .ToList();

        if (toCreate.Count == 0)
        {
            logger.LogInformation(
                "All {Count} configured topics already exist — skipping creation",
                topicOpts.Topics.Count);
            LogPartitionMismatchWarnings(topicOpts, metadata);
            return;
        }

        try
        {
            await adminClient.CreateTopicsAsync(toCreate);

            foreach (var t in toCreate)
                logger.LogInformation(
                    "Created topic {Topic} — partitions={P}, RF={RF}",
                    t.Name, t.NumPartitions, t.ReplicationFactor);
        }
        catch (CreateTopicsException ex)
        {
            foreach (var result in ex.Results)
            {
                if (result.Error.Code == ErrorCode.TopicAlreadyExists)
                    // Race between pods — benign
                    logger.LogDebug("Topic {Topic} already exists (race condition — ok)", result.Topic);
                else
                    logger.LogError(
                        "Failed to create topic {Topic}: [{Code}] {Reason}",
                        result.Topic, result.Error.Code, result.Error.Reason);
            }
        }

        LogPartitionMismatchWarnings(topicOpts, metadata);
    }

    public Task StopAsync(CancellationToken ct) => Task.CompletedTask;

    /// <summary>
    /// Logs a warning when the configured partition count is higher than what
    /// currently exists in the broker. This is the trigger condition for
    /// PartitionMigrationService to start a migration.
    /// </summary>
    private void LogPartitionMismatchWarnings(TopicOptions topicOpts, Metadata metadata)
    {
        var brokerPartitions = metadata.Topics
            .ToDictionary(t => t.Topic, t => t.Partitions.Count);

        foreach (var cfg in topicOpts.Topics)
        {
            if (!brokerPartitions.TryGetValue(cfg.Name, out var current)) continue;
            if (current < cfg.NumPartitions)
                logger.LogWarning(
                    "Topic {Topic} has {Current} partitions but config requires {Target}. " +
                    "PartitionMigrationService will orchestrate a safe migration.",
                    cfg.Name, current, cfg.NumPartitions);
        }
    }

    private static Dictionary<string, string> BuildTopicConfigs(TopicOptions opts) =>
        new()
        {
            ["retention.ms"]        = ((long)TimeSpan.FromDays(7).TotalMilliseconds).ToString(),
            ["min.insync.replicas"] = opts.MinInsyncReplicas.ToString(),
            ["cleanup.policy"]      = "delete",
            ["compression.type"]    = "lz4"
        };
}

// ── Options ────────────────────────────────────────────────────────────────────

public sealed class TopicOptions
{
    public List<TopicConfig> Topics     { get; set; } = [];
    public short MinInsyncReplicas      { get; set; } = 2;
}

public sealed class TopicConfig
{
    public string Name              { get; set; } = default!;
    public int    NumPartitions     { get; set; } = 6;
    public short  ReplicationFactor { get; set; } = 3;
}
