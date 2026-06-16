using System.Diagnostics.Metrics;

namespace KafkaDotnet.Infrastructure.Kafka.Metrics;

/// <summary>
/// Central metric registry for all Kafka and Outbox observability.
/// Singleton — wired into producers, consumers, and the relay service.
/// All meters are exported via OpenTelemetry → Prometheus → Grafana.
///
/// Naming convention follows Prometheus best practices:
///   _total   → Counter
///   _seconds → Histogram (use ms internally, convert in dashboard)
///   no suffix → Gauge
/// </summary>
public sealed class KafkaMetrics : IDisposable
{
    private readonly Meter _kafkaMeter    = new("KafkaDotnet.Kafka",    "1.0");
    private readonly Meter _outboxMeter   = new("KafkaDotnet.Outbox",   "1.0");
    private readonly Meter _consumerMeter = new("KafkaDotnet.Consumer", "1.0");

    // ── Producer ──────────────────────────────────────────────────────────────
    public Counter<long>     MessagesProduced  { get; }
    public Counter<long>     ProduceErrors     { get; }
    public Histogram<double> ProduceLatencyMs  { get; }

    // ── Consumer ──────────────────────────────────────────────────────────────
    public Counter<long>     MessagesConsumed    { get; }
    public Counter<long>     DuplicatesSkipped   { get; }
    public Counter<long>     MessagesDeadLettered { get; }
    public Histogram<double> ConsumeLatencyMs    { get; }

    // ── Consumer lag (reported by ConsumerLagReporter background job) ─────────
    // Tag: consumer_group, topic, partition
    // Alert when lag > threshold for > N minutes
    public ObservableGauge<long> ConsumerLag   { get; }

    // ── Outbox ────────────────────────────────────────────────────────────────
    public ObservableGauge<int> OutboxPendingCount { get; }
    public Counter<long>        OutboxRelayed      { get; }
    public Counter<long>        OutboxRelayErrors  { get; }
    public Histogram<double>    RelayLatencyMs     { get; }
    public ObservableGauge<int> OutboxStaleClaimed { get; } // stuck claimed rows

    private volatile int  _pendingCount;
    private volatile int  _staleClaimed;
    private readonly System.Collections.Concurrent.ConcurrentDictionary<string, long> _lagByPartition = new();

    public KafkaMetrics()
    {
        MessagesProduced    = _kafkaMeter.CreateCounter<long>("kafka_messages_produced_total");
        ProduceErrors       = _kafkaMeter.CreateCounter<long>("kafka_produce_errors_total");
        ProduceLatencyMs    = _kafkaMeter.CreateHistogram<double>("kafka_produce_duration_ms");

        MessagesConsumed    = _consumerMeter.CreateCounter<long>("kafka_messages_consumed_total");
        DuplicatesSkipped   = _consumerMeter.CreateCounter<long>("kafka_duplicates_skipped_total");
        MessagesDeadLettered = _consumerMeter.CreateCounter<long>("kafka_messages_dead_lettered_total");
        ConsumeLatencyMs    = _consumerMeter.CreateHistogram<double>("kafka_consume_handler_duration_ms");

        ConsumerLag         = _consumerMeter.CreateObservableGauge<long>(
            "kafka_consumer_lag",
            () => _lagByPartition.Select(kv =>
            {
                var parts = kv.Key.Split('|');
                return new Measurement<long>(kv.Value,
                    new("consumer_group", parts[0]),
                    new("topic",          parts[1]),
                    new("partition",      parts[2]));
            }));

        OutboxPendingCount  = _outboxMeter.CreateObservableGauge<int>(
            "outbox_pending_count", () => _pendingCount);
        OutboxRelayed       = _outboxMeter.CreateCounter<long>("outbox_messages_relayed_total");
        OutboxRelayErrors   = _outboxMeter.CreateCounter<long>("outbox_relay_errors_total");
        RelayLatencyMs      = _outboxMeter.CreateHistogram<double>("outbox_relay_duration_ms");
        OutboxStaleClaimed  = _outboxMeter.CreateObservableGauge<int>(
            "outbox_stale_claimed_count", () => _staleClaimed);
    }

    public void SetPendingCount(int count)   => _pendingCount  = count;
    public void SetStaleClaimed(int count)   => _staleClaimed  = count;
    public void SetConsumerLag(string group, string topic, int partition, long lag) =>
        _lagByPartition[$"{group}|{topic}|{partition}"] = lag;

    public void Dispose()
    {
        _kafkaMeter.Dispose();
        _outboxMeter.Dispose();
        _consumerMeter.Dispose();
    }
}
