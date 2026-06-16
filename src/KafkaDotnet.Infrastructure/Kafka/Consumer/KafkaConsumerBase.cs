using System.Collections.Concurrent;
using System.Diagnostics;
using Confluent.Kafka;
using Confluent.SchemaRegistry;
using KafkaDotnet.Infrastructure.Kafka.Metrics;
using KafkaDotnet.Infrastructure.Kafka.Topics;
using Confluent.SchemaRegistry.Serdes;
using KafkaDotnet.SharedKernel.Abstractions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Polly;
using Polly.Retry;

namespace KafkaDotnet.Infrastructure.Kafka.Consumer;

/// <summary>
/// Generic background consumer base with Schema Registry deserialization.
///
/// Pipeline: Schema Registry deserialize → idempotency check →
///           handle (Polly retry) → manual offset commit → DLT on exhaustion.
///
/// Deserialization: Confluent JsonDeserializer<TEvent> reads the 5-byte Confluent
/// wire format prefix [0x00][schema-id], fetches the schema from CachedSchemaRegistryClient
/// (network call only on first message per schema id, then cached), and validates the
/// payload against the registered JSON Schema before returning the typed object.
/// This means a producer sending a message that violates the schema will be caught
/// HERE at consume time — the deserializer throws SerializationException.
///
/// Two idempotency modes:
///   UseDbIdempotency = false (default) → Redis SET NX before HandleAsync.
///   UseDbIdempotency = true            → base skips check; subclass owns it in its own TX.
///
/// DLT producer is created once at startup and reused — not per-message.
/// </summary>
public abstract class KafkaConsumerBase<TEvent>(
    IServiceScopeFactory scopeFactory,
    IOptions<KafkaOptions> kafkaOptions,
    ISchemaRegistryClient schemaRegistry,
    PartitionMigrationState migrationState,
    KafkaMetrics metrics,
    ILogger logger
) : BackgroundService where TEvent : IIntegrationEvent
{
    private IProducer<string, byte[]>? _dltProducer;
    // Per-partition semaphores ensure ordering within a partition while allowing
    // parallelism across partitions
    private readonly ConcurrentDictionary<int, SemaphoreSlim> _partitionLocks = new();

    protected abstract string Topic { get; }
    protected abstract string ConsumerGroupId { get; }
    protected virtual int MaxRetries => 3;

    /// <summary>
    /// Max messages processed concurrently from different partitions.
    /// Messages from the SAME partition are always processed sequentially (Kafka ordering guarantee).
    /// Increase for consumers with high-latency I/O (payment gateway, external APIs).
    /// Default 4 = reasonable for DB-bound consumers.
    /// </summary>
    protected virtual int MaxConcurrentMessages => 4;

    /// <summary>
    /// FetchMaxWaitMs: how long the broker waits before returning an empty fetch response.
    /// Default (500ms) adds up to 500ms latency per saga step at low message rates.
    ///
    /// Latency-sensitive consumers (payment, inventory, order-saga): 50ms
    ///   - Each saga step fires ~1 message; we want to process it immediately
    ///   - At 1 order/second, 500ms default adds 500ms per step × 4 steps = 2s saga delay
    ///
    /// Throughput-sensitive consumers (notification, reporting): 200ms
    ///   - Slightly larger batches reduce per-message overhead
    ///   - Small extra latency is acceptable for non-critical notifications
    ///
    /// FetchMinBytes=1: respond as soon as any data is available.
    /// Default=1 so this is explicit for clarity.
    /// </summary>
    protected virtual int FetchMaxWaitMs => 50;

    /// <summary>
    /// false → base runs Redis idempotency before HandleAsync.
    /// true  → subclass runs DB-transactional idempotency inside HandleAsync.
    /// </summary>
    protected virtual bool UseDbIdempotency => false;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var opts = kafkaOptions.Value;

        // DLT producer sends raw bytes — preserves the original Confluent wire-format
        // payload so the DLT consumer can inspect schema id and deserialize normally
        _dltProducer = new ProducerBuilder<string, byte[]>(new ProducerConfig
        {
            BootstrapServers = opts.BootstrapServers,
            Acks             = Acks.All
        })
        .SetErrorHandler((_, e) => logger.LogError("DLT producer error: {Reason}", e.Reason))
        .Build();

        var strategy = opts.SubjectNameStrategy switch
        {
            "Record"      => SubjectNameStrategy.Record,
            "TopicRecord" => SubjectNameStrategy.TopicRecord,
            _             => SubjectNameStrategy.Topic
        };

        // JsonDeserializer validates the payload against the schema in the registry.
        // UseLatestVersion=false (default) — uses the schema id embedded in the message,
        // not the latest registered version. This is correct: the message was produced
        // under a specific schema version and should be read under the same version.
        var deserializer = new JsonDeserializer<TEvent>(schemaRegistry, new JsonDeserializerConfig
        {
            SubjectNameStrategy = strategy,
            UseLatestVersion    = false
        });

        var consumerConfig = new ConsumerConfig
        {
            BootstrapServers      = opts.BootstrapServers,
            GroupId               = ConsumerGroupId,
            AutoOffsetReset       = AutoOffsetReset.Earliest,
            EnableAutoCommit      = false,    // manual commit — offset advanced only after success
            EnableAutoOffsetStore = false,
            IsolationLevel        = IsolationLevel.ReadCommitted,
            MaxPollIntervalMs     = 300_000,
            SessionTimeoutMs      = 30_000,

            // ── Latency tuning ────────────────────────────────────────────────
            // FetchMinBytes=1: broker responds as soon as any data is available.
            // FetchMaxWaitMs:  per-consumer override — latency-sensitive consumers
            //   (payment, order-saga) use 50ms; notification uses 200ms.
            // At low order volume (1/sec), the default 500ms FetchMaxWaitMs adds
            // up to 500ms latency per saga step × 4 steps = 2s end-to-end delay
            // BEFORE any handler runs. These settings eliminate that dead time.
            FetchMinBytes         = 1,
            FetchWaitMaxMs        = FetchMaxWaitMs
        };

        // Consumer reads raw bytes so we can hand them to the JsonDeserializer
        using var consumer = new ConsumerBuilder<string, byte[]>(consumerConfig)
            .SetErrorHandler((_, e) => logger.LogError("[{Group}] Kafka error: {Reason}", ConsumerGroupId, e.Reason))
            .SetPartitionsAssignedHandler((_, partitions) =>
                logger.LogInformation("[{Group}] Assigned: {Partitions}",
                    ConsumerGroupId, string.Join(", ", partitions)))
            .SetPartitionsRevokedHandler((_, partitions) =>
                logger.LogWarning("[{Group}] Revoked: {Partitions}",
                    ConsumerGroupId, string.Join(", ", partitions)))
            .Build();

        // ── Migration-aware subscription ─────────────────────────────────────
        // During Draining phase: subscribe to BOTH old topic (drain remaining)
        // and shadow topic (process new messages). Idempotency handles any
        // duplicates that appear on both topics during the overlap window.
        var migration = await migrationState.GetAsync(Topic);
        var topicsToSubscribe = migration?.Phase == MigrationPhase.Draining
            ? new[] { Topic, migration.ShadowTopic }
            : new[] { Topic };

        consumer.Subscribe(topicsToSubscribe);
        logger.LogInformation("[{Group}] Subscribed to: {Topics}",
            ConsumerGroupId, string.Join(", ", topicsToSubscribe));

        var retryPipeline        = BuildRetryPipeline();
        // Global semaphore caps total concurrent message processing across all partitions
        using var globalSemaphore = new SemaphoreSlim(MaxConcurrentMessages, MaxConcurrentMessages);
        var activeTasks           = new List<Task>();

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var result = consumer.Consume(TimeSpan.FromMilliseconds(100));
                if (result?.Message is null) continue;

                // Per-partition lock: messages from the same partition are queued sequentially.
                // Messages from different partitions can run in parallel up to MaxConcurrentMessages.
                var partitionLock = _partitionLocks.GetOrAdd(
                    result.Partition.Value, _ => new SemaphoreSlim(1, 1));

                await globalSemaphore.WaitAsync(stoppingToken);

                var task = Task.Run(async () =>
                {
                    await partitionLock.WaitAsync(stoppingToken);
                    try
                    {
                        var sw = Stopwatch.StartNew();
                        await ProcessMessageAsync(result, consumer, deserializer, retryPipeline, stoppingToken);
                        metrics.MessagesConsumed.Add(1,
                            new("topic", Topic),
                            new("partition", result.Partition.Value.ToString()),
                            new("consumer_group", ConsumerGroupId));
                        metrics.ConsumeLatencyMs.Record(sw.ElapsedMilliseconds,
                            new("topic", Topic));
                    }
                    finally
                    {
                        partitionLock.Release();
                        globalSemaphore.Release();
                    }
                }, stoppingToken);

                activeTasks.Add(task);

                // Prune completed tasks periodically to avoid unbounded list growth
                if (activeTasks.Count > MaxConcurrentMessages * 2)
                    activeTasks.RemoveAll(t => t.IsCompleted);
            }
            catch (OperationCanceledException) { break; }
            catch (ConsumeException ex)
            {
                logger.LogError(ex, "[{Group}] ConsumeException on {Topic}", ConsumerGroupId, Topic);
            }
        }

        // Drain in-flight tasks before stopping
        try { await Task.WhenAll(activeTasks); }
        catch (Exception ex) { logger.LogError(ex, "[{Group}] Error draining active tasks", ConsumerGroupId); }

        consumer.Close();
    }

    private async Task ProcessMessageAsync(
        ConsumeResult<string, byte[]> result,
        IConsumer<string, byte[]> consumer,
        JsonDeserializer<TEvent> deserializer,
        ResiliencePipeline retryPipeline,
        CancellationToken ct)
    {
        // ── 1. Schema Registry deserialization ────────────────────────────────
        // Validates the wire-format prefix, fetches schema by id (cached after first call),
        // validates payload against JSON Schema, then deserializes to TEvent.
        TEvent? evt;
        try
        {
            evt = await deserializer.DeserializeAsync(
                result.Message.Value,
                result.Message.Value is null,
                new SerializationContext(MessageComponentType.Value, Topic));

            if (evt is null) throw new InvalidOperationException("Deserializer returned null");
        }
        catch (Exception ex)
        {
            // Poison message — bad wire format, unknown schema id, or schema validation failure.
            // Cannot recover — commit offset to advance past it.
            logger.LogError(ex,
                "[{Group}] Schema deserialization failed — skipping poison message. " +
                "Topic={Topic} Offset={Offset} ErrorType={ErrorType}",
                ConsumerGroupId, Topic, result.Offset, ex.GetType().Name);

            CommitOffset(consumer, result);
            return;
        }

        await using var scope = scopeFactory.CreateAsyncScope();

        // ── 2. Idempotency (Redis — only when not using DB-TX idempotency) ────
        if (!UseDbIdempotency)
        {
            var redisIdempotency = scope.ServiceProvider
                .GetRequiredKeyedService<IIdempotencyService>("redis");

            bool isNew = await redisIdempotency.TryMarkProcessedAsync(ConsumerGroupId, evt.EventId, ct);
            if (!isNew)
            {
                CommitOffset(consumer, result);
                return;
            }
        }

        // ── 3. Handle with Polly retry ────────────────────────────────────────
        try
        {
            await retryPipeline.ExecuteAsync(async token =>
                await HandleAsync(scope.ServiceProvider, evt, token), ct);

            CommitOffset(consumer, result);
        }
        catch (Exception ex)
        {
            logger.LogError(ex,
                "[{Group}] Handler exhausted retries — sending to DLT. " +
                "Topic={Topic} EventId={EventId}",
                ConsumerGroupId, Topic, evt.EventId);

            await SendToDltAsync(result, ex, ct);
            CommitOffset(consumer, result);
        }
    }

    /// <summary>Implement event handling logic in subclasses.</summary>
    protected abstract Task HandleAsync(IServiceProvider services, TEvent evt, CancellationToken ct);

    private async Task SendToDltAsync(
        ConsumeResult<string, byte[]> original,
        Exception ex,
        CancellationToken ct)
    {
        if (_dltProducer is null || original.Message.Value is null) return;

        try
        {
            // Forward the raw bytes — preserves schema id so DLT consumers
            // can deserialize using the same Schema Registry client
            await _dltProducer.ProduceAsync($"{Topic}.DLT", new Message<string, byte[]>
            {
                Key   = original.Message.Key,
                Value = original.Message.Value,   // original wire-format bytes
                Headers = new Headers
                {
                    { "original-topic",  Encode(Topic) },
                    { "original-offset", Encode(original.Offset.ToString()) },
                    { "consumer-group",  Encode(ConsumerGroupId) },
                    { "error-message",   Encode(ex.Message[..Math.Min(ex.Message.Length, 500)]) },
                    { "failed-at",       Encode(DateTime.UtcNow.ToString("O")) }
                }
            }, ct);
        }
        catch (Exception dltEx)
        {
            logger.LogCritical(dltEx, "Failed to send message to DLT {Topic}.DLT", Topic);
        }
    }

    private static void CommitOffset(IConsumer<string, byte[]> consumer, ConsumeResult<string, byte[]> result)
    {
        consumer.StoreOffset(result);
        consumer.Commit(result);
    }

    private static byte[] Encode(string s) => System.Text.Encoding.UTF8.GetBytes(s);

    private ResiliencePipeline BuildRetryPipeline() =>
        new ResiliencePipelineBuilder()
            .AddRetry(new RetryStrategyOptions
            {
                MaxRetryAttempts = MaxRetries,
                Delay            = TimeSpan.FromMilliseconds(200),
                BackoffType      = DelayBackoffType.Exponential,
                UseJitter        = true,
                OnRetry = args =>
                {
                    logger.LogWarning("[{Group}] Retry {Attempt}/{Max} for {Topic}",
                        ConsumerGroupId, args.AttemptNumber + 1, MaxRetries, Topic);
                    return ValueTask.CompletedTask;
                }
            })
            .Build();

    public override void Dispose()
    {
        _dltProducer?.Flush(TimeSpan.FromSeconds(5));
        _dltProducer?.Dispose();
        base.Dispose();
    }
}

public sealed class KafkaOptions
{
    public string BootstrapServers    { get; set; } = "localhost:9092";
    public string SchemaRegistryUrl   { get; set; } = "http://localhost:8081";

    /// <summary>
    /// true  = auto-register on first produce (dev only).
    /// false = require pre-registration via CI pipeline (staging/prod).
    /// </summary>
    public bool   AutoRegisterSchemas   { get; set; } = false;

    /// <summary>Topic | Record | TopicRecord — controls subject name in Schema Registry.</summary>
    public string SubjectNameStrategy   { get; set; } = "Topic";

    /// <summary>Optional basic-auth credentials for secured Schema Registry deployments.</summary>
    public string? SchemaRegistryUsername { get; set; }
    public string? SchemaRegistryPassword { get; set; }
}
