using Confluent.Kafka;
using KafkaDotnet.Contracts;
using KafkaDotnet.Infrastructure.Kafka.Consumer;
using KafkaDotnet.Infrastructure.Kafka.Metrics;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace KafkaDotnet.Infrastructure.BackgroundJobs;

/// <summary>
/// Polls Kafka broker watermarks every 15 seconds and reports consumer group lag
/// per topic per partition to KafkaMetrics, which exports it to Prometheus.
///
/// Why this matters:
///   Consumer lag = high watermark offset - committed consumer offset.
///   A lag of 0 means the consumer is caught up.
///   A growing lag means the consumer is slower than the producer.
///
///   Without this metric:
///     - Slow consumers are invisible until customers complain
///     - You cannot tell if the relay is keeping up with order volume
///     - You cannot alert before customer impact
///
///   With this metric:
///     - Grafana alert: "consumer lag on orders.created > 1000 for 5 minutes"
///       triggers before the inventory team sees delayed reservations
///     - SLO: 99th percentile end-to-end latency correlates with outbox + consumer lag
///
/// Consumer groups monitored are defined in ConsumerGroups constants.
/// Topics monitored = all topics in KafkaTopics constants.
/// </summary>
public sealed class ConsumerLagReporter(
    IOptions<KafkaOptions> kafkaOptions,
    KafkaMetrics metrics,
    ILogger<ConsumerLagReporter> logger
) : BackgroundService
{
    private static readonly TimeSpan Interval = TimeSpan.FromSeconds(15);

    // Consumer groups to monitor — extend when new services are added
    private static readonly string[] Groups =
    [
        ConsumerGroups.InventoryService,
        ConsumerGroups.NotificationService,
        ConsumerGroups.OrderSaga,
        ConsumerGroups.PaymentService
    ];

    // Topics to monitor
    private static readonly string[] Topics =
    [
        KafkaTopics.OrdersCreated,
        KafkaTopics.OrdersCancelled,
        KafkaTopics.OrdersConfirmed,
        KafkaTopics.InventoryReserved,
        KafkaTopics.InventoryReservationFailed,
        KafkaTopics.PaymentAuthorised,
        KafkaTopics.PaymentCaptured,
        KafkaTopics.PaymentFailed
    ];

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        // Delay startup — let consumers connect and commit initial offsets first
        await Task.Delay(TimeSpan.FromSeconds(30), stoppingToken);

        logger.LogInformation("ConsumerLagReporter started — monitoring {Groups} groups across {Topics} topics",
            Groups.Length, Topics.Length);

        using var adminClient = new AdminClientBuilder(new AdminClientConfig
        {
            BootstrapServers = kafkaOptions.Value.BootstrapServers
        }).Build();

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await ReportLagAsync(adminClient, stoppingToken);
            }
            catch (OperationCanceledException) { break; }
            catch (Exception ex)
            {
                logger.LogError(ex, "ConsumerLagReporter error");
            }

            await Task.Delay(Interval, stoppingToken);
        }
    }

    private async Task ReportLagAsync(IAdminClient adminClient, CancellationToken ct)
    {
        // Get high watermarks for all monitored topics
        var watermarks = new Dictionary<TopicPartition, WatermarkOffsets>();

        foreach (var topic in Topics)
        {
            try
            {
                var metadata = adminClient.GetMetadata(topic, TimeSpan.FromSeconds(5));
                var topicMeta = metadata.Topics.FirstOrDefault(t => t.Topic == topic);
                if (topicMeta is null) continue;

                foreach (var partition in topicMeta.Partitions)
                {
                    var tp = new TopicPartition(topic, partition.PartitionId);
                    var wm = adminClient.QueryWatermarkOffsets(tp, TimeSpan.FromSeconds(3));
                    watermarks[tp] = wm;
                }
            }
            catch (Exception ex)
            {
                logger.LogWarning(ex, "Could not get watermarks for topic {Topic}", topic);
            }
        }

        // Get committed offsets for each consumer group
        foreach (var group in Groups)
        {
            try
            {
                var tps = watermarks.Keys.ToList();
                var committed = adminClient.ListConsumerGroupOffsets(
                [new ConsumerGroupTopicPartitions(group, tps)]);

                foreach (var result in committed)
                {
                    foreach (var tpo in result.Partitions)
                    {
                        if (!watermarks.TryGetValue(
                                new TopicPartition(tpo.Topic, tpo.Partition), out var wm))
                            continue;

                        // Committed offset of -1001 = no offset committed yet = lag = high watermark
                        var committedOffset = tpo.Offset.Value < 0 ? 0 : tpo.Offset.Value;
                        var lag             = Math.Max(0, wm.High.Value - committedOffset);

                        metrics.SetConsumerLag(group, tpo.Topic, tpo.Partition.Value, lag);

                        if (lag > 500)
                            logger.LogWarning(
                                "High consumer lag: group={Group} topic={Topic} p={Partition} lag={Lag}",
                                group, tpo.Topic, tpo.Partition.Value, lag);
                    }
                }
            }
            catch (Exception ex)
            {
                logger.LogWarning(ex, "Could not get committed offsets for group {Group}", group);
            }
        }
    }
}
