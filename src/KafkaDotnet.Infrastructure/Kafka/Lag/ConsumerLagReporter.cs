using Confluent.Kafka;
using Confluent.Kafka.Admin;
using KafkaDotnet.Infrastructure.Kafka.Consumer;
using KafkaDotnet.Infrastructure.Kafka.Metrics;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace KafkaDotnet.Infrastructure.Kafka.Lag;

/// <summary>
/// Periodically queries Kafka broker for consumer group lag and publishes
/// per-partition lag as an Observable Gauge in KafkaMetrics.
///
/// Why this is critical for diagnosing "delays in billing notifications":
///   Without lag reporting, you cannot tell whether the delay is:
///   (a) Outbox relay is slow (messages not getting INTO Kafka)
///   (b) Consumer handler is slow (messages IN Kafka but not processed)
///   (c) Consumer group has too few instances (lag growing on some partitions)
///
/// Grafana alert:  kafka_consumer_lag{consumer_group="payment-service"} > 1000
///   → "payment-service is falling behind — add more consumer pods"
///
/// Grafana alert:  kafka_consumer_lag{consumer_group="order-saga"} > 500
///   → "order saga not processing fast enough — investigate handler latency"
///
/// Runs every 15 seconds. Uses AdminClient.ListConsumerGroupOffsetsAsync
/// combined with QueryWatermarkOffsets to compute lag = high_watermark - committed.
/// </summary>
public sealed class ConsumerLagReporter(
    IOptions<KafkaOptions> kafkaOptions,
    IOptions<LagReporterOptions> lagOptions,
    KafkaMetrics metrics,
    ILogger<ConsumerLagReporter> logger
) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var opts         = lagOptions.Value;
        var interval     = TimeSpan.FromSeconds(opts.PollIntervalSeconds);

        using var adminClient = new AdminClientBuilder(new AdminClientConfig
        {
            BootstrapServers = kafkaOptions.Value.BootstrapServers
        }).Build();

        logger.LogInformation(
            "ConsumerLagReporter started — groups={Groups}, interval={Interval}s",
            string.Join(", ", opts.ConsumerGroups), opts.PollIntervalSeconds);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await ReportLagAsync(adminClient, opts.ConsumerGroups, stoppingToken);
            }
            catch (OperationCanceledException) { break; }
            catch (Exception ex)
            {
                logger.LogWarning(ex, "ConsumerLagReporter error — will retry");
            }

            await Task.Delay(interval, stoppingToken);
        }
    }

    private async Task ReportLagAsync(
        IAdminClient adminClient,
        List<string> consumerGroups,
        CancellationToken ct)
    {
        // Fetch committed offsets for all consumer groups in one call
        var groupSpecs = consumerGroups
            .Select(g => new ConsumerGroupTopicPartitions(g))
            .ToList();

        var committed = await adminClient.ListConsumerGroupOffsetsAsync(
            groupSpecs,
            new ListConsumerGroupOffsetsOptions { RequireStableOffsets = false });

        foreach (var groupResult in committed)
        {
            if (groupResult.Error.IsError)
            {
                logger.LogWarning(
                    "Lag check failed for group {Group}: {Error}",
                    groupResult.Group, groupResult.Error.Reason);
                continue;
            }

            long totalGroupLag = 0;

            foreach (var tpo in groupResult.Partitions)
            {
                if (tpo.Error.IsError || tpo.Offset == Offset.Unset) continue;

                try
                {
                    var watermark = adminClient.QueryWatermarkOffsets(
                        new TopicPartition(tpo.Topic, tpo.Partition),
                        TimeSpan.FromSeconds(3));

                    var lag = Math.Max(0, watermark.High.Value - tpo.Offset.Value);

                    metrics.SetConsumerLag(
                        groupResult.Group, tpo.Topic, tpo.Partition.Value, lag);

                    totalGroupLag += lag;

                    if (lag > 5000)
                        logger.LogWarning(
                            "HIGH LAG: group={Group} topic={Topic} partition={Partition} lag={Lag}",
                            groupResult.Group, tpo.Topic, tpo.Partition.Value, lag);
                }
                catch (KafkaException ex)
                {
                    logger.LogDebug(ex,
                        "Could not query watermark for {Topic}:{Partition}",
                        tpo.Topic, tpo.Partition.Value);
                }
            }

            logger.LogDebug(
                "Lag: group={Group} totalLag={Total}",
                groupResult.Group, totalGroupLag);
        }
    }
}

public sealed class LagReporterOptions
{
    /// <summary>Consumer groups to monitor. Add every group that matters for latency SLOs.</summary>
    public List<string> ConsumerGroups    { get; set; } = [];
    public int          PollIntervalSeconds { get; set; } = 15;
}
