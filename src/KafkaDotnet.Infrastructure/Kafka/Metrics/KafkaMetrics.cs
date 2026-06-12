using System.Diagnostics.Metrics;

namespace KafkaDotnet.Infrastructure.Kafka.Metrics;

/// <summary>
/// Named meters for Kafka and Outbox observability.
/// Injected into producers/relay/consumers and exported to Prometheus via OpenTelemetry.
/// </summary>
public sealed class KafkaMetrics : IDisposable
{
    private readonly Meter _kafkaMeter  = new("KafkaDotnet.Kafka",  "1.0");
    private readonly Meter _outboxMeter = new("KafkaDotnet.Outbox", "1.0");

    // ── Producer ──────────────────────────────────────────────────────────────
    public Counter<long>   MessagesProduced    { get; }
    public Counter<long>   ProduceErrors       { get; }
    public Histogram<double> ProduceLatencyMs  { get; }

    // ── Consumer ──────────────────────────────────────────────────────────────
    public Counter<long>   MessagesConsumed    { get; }
    public Counter<long>   DuplicatesSkipped   { get; }
    public Counter<long>   MessagesDeadLettered { get; }

    // ── Outbox ────────────────────────────────────────────────────────────────
    public ObservableGauge<int> OutboxPendingCount { get; }
    public Counter<long>        OutboxRelayed      { get; }
    public Counter<long>        OutboxRelayErrors  { get; }
    public Histogram<double>    RelayLatencyMs     { get; }

    private int _pendingCount;

    public KafkaMetrics()
    {
        MessagesProduced     = _kafkaMeter.CreateCounter<long>("kafka_messages_produced_total");
        ProduceErrors        = _kafkaMeter.CreateCounter<long>("kafka_produce_errors_total");
        ProduceLatencyMs     = _kafkaMeter.CreateHistogram<double>("kafka_produce_duration_ms");

        MessagesConsumed     = _kafkaMeter.CreateCounter<long>("kafka_messages_consumed_total");
        DuplicatesSkipped    = _kafkaMeter.CreateCounter<long>("kafka_duplicates_skipped_total");
        MessagesDeadLettered = _kafkaMeter.CreateCounter<long>("kafka_messages_dead_lettered_total");

        OutboxPendingCount   = _outboxMeter.CreateObservableGauge<int>(
                                   "outbox_pending_count", () => _pendingCount);
        OutboxRelayed        = _outboxMeter.CreateCounter<long>("outbox_messages_relayed_total");
        OutboxRelayErrors    = _outboxMeter.CreateCounter<long>("outbox_relay_errors_total");
        RelayLatencyMs       = _outboxMeter.CreateHistogram<double>("outbox_relay_duration_ms");
    }

    public void SetPendingCount(int count) => _pendingCount = count;

    public void Dispose()
    {
        _kafkaMeter.Dispose();
        _outboxMeter.Dispose();
    }
}
