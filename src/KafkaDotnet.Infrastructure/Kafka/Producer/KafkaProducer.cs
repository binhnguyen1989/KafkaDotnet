using Confluent.Kafka;
using Confluent.SchemaRegistry;
using Confluent.SchemaRegistry.Serdes;
using KafkaDotnet.Infrastructure.Kafka.Consumer;
using KafkaDotnet.Infrastructure.Kafka.Topics;
using KafkaDotnet.SharedKernel.Abstractions;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace KafkaDotnet.Infrastructure.Kafka.Producer;

/// <summary>
/// Singleton Kafka producer with Schema Registry integration, explicit partition key
/// routing, and partition-migration dual-write support.
///
/// Normal operation (no migration active):
///   ProduceAsync → topic → partition via murmur2(key) mod num_partitions
///
/// During DualWrite phase:
///   ProduceAsync → canonical topic  (old partition count, for in-flight consumers)
///               → shadow topic      (new partition count, for new consumers)
///   Both writes use the same key → ordering preserved on both topics independently.
///   If the shadow write fails, the canonical write is NOT rolled back — the shadow
///   will eventually catch up when the relay re-processes the outbox row.
///   If the canonical write fails, the whole outbox row is retried, so both writes
///   are retried together.
///
/// During Draining phase:
///   ProduceAsync → shadow topic ONLY (old topic consumers are finishing up)
///
/// During Complete phase (shadow is canonical):
///   Producer uses the shadow topic name as the canonical topic going forward.
///   Config update + redeploy finalises this.
/// </summary>
public sealed class SchemaRegistryProducer : IKafkaProducer, IDisposable
{
    private readonly ISchemaRegistryClient _schemaRegistry;
    private readonly PartitionMigrationState _migrationState;
    private readonly KafkaOptions _opts;
    private readonly ILogger<SchemaRegistryProducer> _logger;

    private readonly Dictionary<Type, object> _producers = new();
    private readonly Lock _producerLock = new();

    public SchemaRegistryProducer(
        ISchemaRegistryClient schemaRegistry,
        PartitionMigrationState migrationState,
        IOptions<KafkaOptions> options,
        ILogger<SchemaRegistryProducer> logger)
    {
        _schemaRegistry = schemaRegistry;
        _migrationState = migrationState;
        _opts           = options.Value;
        _logger         = logger;
    }

    /// <param name="topic">Canonical topic name (from KafkaTopics constants).</param>
    /// <param name="partitionKey">
    ///   Explicit partition routing key override.
    ///   null → PartitionKeySelector.SelectKey(event) → AggregateId.
    /// </param>
    public async Task ProduceAsync<T>(
        string topic,
        string? partitionKey,
        T message,
        CancellationToken ct = default)
        where T : class, IIntegrationEvent
    {
        var key = partitionKey ?? PartitionKeySelector.SelectKey(message);

        // ── Check migration state for this topic ──────────────────────────────
        var migration = await _migrationState.GetAsync(topic);

        switch (migration?.Phase)
        {
            case MigrationPhase.DualWrite:
                // Write to canonical topic first — if this fails, outbox retries both
                await ProduceToTopicAsync(topic, key, message, ct);

                // Then write to shadow — best effort (shadow may lag behind on failure)
                try
                {
                    await ProduceToTopicAsync(migration.ShadowTopic, key, message, ct);
                    _logger.LogDebug(
                        "DualWrite: produced {EventType} to {Canonical} and {Shadow}",
                        message.EventType, topic, migration.ShadowTopic);
                }
                catch (Exception ex)
                {
                    // Shadow write failure is non-fatal — consumers are still on canonical.
                    // The outbox row is NOT marked processed yet (relay handles this),
                    // so the shadow will receive the message on the next relay cycle.
                    _logger.LogWarning(ex,
                        "DualWrite shadow write failed for {Topic} → {Shadow}. " +
                        "Will retry via outbox relay.",
                        topic, migration.ShadowTopic);
                }
                break;

            case MigrationPhase.Draining:
                // Only write to shadow — old topic is being drained by existing consumers
                await ProduceToTopicAsync(migration.ShadowTopic, key, message, ct);
                _logger.LogDebug(
                    "Draining: produced {EventType} to shadow {Shadow} only",
                    message.EventType, migration.ShadowTopic);
                break;

            case MigrationPhase.Complete:
                // Shadow is now canonical — but config hasn't been updated yet.
                // Write to shadow to avoid dropping messages during the config update window.
                await ProduceToTopicAsync(migration.ShadowTopic, key, message, ct);
                _logger.LogWarning(
                    "Migration Complete for {Topic}: writing to {Shadow}. " +
                    "Update topic name in appsettings and redeploy to finalise.",
                    topic, migration.ShadowTopic);
                break;

            default:
                // No migration — normal path
                await ProduceToTopicAsync(topic, key, message, ct);
                break;
        }
    }

    private async Task ProduceToTopicAsync<T>(
        string topic,
        string key,
        T message,
        CancellationToken ct)
        where T : class, IIntegrationEvent
    {
        var producer = GetOrCreateProducer<T>();

        try
        {
            var result = await producer.ProduceAsync(topic, new Message<string, T>
            {
                Key   = key,
                Value = message,
                Headers = new Headers
                {
                    { "event-type",    Encode(message.EventType) },
                    { "event-id",      Encode(message.EventId.ToString()) },
                    { "partition-key", Encode(key) }
                }
            }, ct);

            _logger.LogDebug(
                "Produced {EventType} key={Key} → {Topic} p={Partition} o={Offset}",
                message.EventType, key, result.Topic, result.Partition.Value, result.Offset.Value);
        }
        catch (SchemaRegistryException ex)
        {
            _logger.LogCritical(ex,
                "Schema not registered for {Type} on {Topic}. " +
                "Run register-schemas.sh before deploying.",
                typeof(T).Name, topic);
            throw;
        }
        catch (ProduceException<string, T> ex) when (ex.Error.IsFatal)
        {
            _logger.LogCritical(ex, "Fatal producer error on {Topic}", topic);
            throw;
        }
        catch (ProduceException<string, T> ex)
        {
            _logger.LogError(ex, "Produce failed {Topic}: {Reason}", topic, ex.Error.Reason);
            throw;
        }
    }

    private IProducer<string, T> GetOrCreateProducer<T>() where T : class, IIntegrationEvent
    {
        lock (_producerLock)
        {
            if (_producers.TryGetValue(typeof(T), out var cached))
                return (IProducer<string, T>)cached;

            var strategy = _opts.SubjectNameStrategy switch
            {
                "Record"      => SubjectNameStrategy.Record,
                "TopicRecord" => SubjectNameStrategy.TopicRecord,
                _             => SubjectNameStrategy.Topic
            };

            var producer = new ProducerBuilder<string, T>(new ProducerConfig
            {
                BootstrapServers      = _opts.BootstrapServers,
                Acks                  = Acks.All,
                EnableIdempotence     = true,
                MessageSendMaxRetries = 3,
                RetryBackoffMs        = 100,
                LingerMs              = 5,
                BatchSize             = 32768
            })
            .SetValueSerializer(new JsonSerializer<T>(_schemaRegistry, new JsonSerializerConfig
            {
                AutoRegisterSchemas = _opts.AutoRegisterSchemas,
                UseLatestVersion    = true,
                SubjectNameStrategy = strategy
            }))
            .SetErrorHandler((_, e) =>
                _logger.LogError("Producer error: {Reason} (Fatal={Fatal})", e.Reason, e.IsFatal))
            .Build();

            _producers[typeof(T)] = producer;
            return producer;
        }
    }

    private static byte[] Encode(string s) => System.Text.Encoding.UTF8.GetBytes(s);

    public void Dispose()
    {
        lock (_producerLock)
        {
            foreach (var p in _producers.Values)
                try { (p as IDisposable)?.Dispose(); } catch { /* best effort */ }
        }
        _schemaRegistry.Dispose();
    }
}
