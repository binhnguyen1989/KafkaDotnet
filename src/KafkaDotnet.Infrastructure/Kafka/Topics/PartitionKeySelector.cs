using KafkaDotnet.Contracts.Events;
using KafkaDotnet.SharedKernel.Abstractions;

namespace KafkaDotnet.Infrastructure.Kafka.Topics;

/// <summary>
/// Controls the partition key (message Key) for each integration event type.
///
/// The Kafka broker hashes the key with murmur2 mod num_partitions to pick a partition.
/// All messages with the same key → same partition → total ordering for that key.
///
/// Rules for choosing a partition key:
///   1. Use the entity that must be ordered (Order ID, Customer ID, Product ID).
///   2. HIGH cardinality keys distribute load evenly across partitions.
///   3. LOW cardinality keys (e.g. "all orders" = 1 key) funnel everything to 1 partition.
///   4. null key → round-robin across all partitions (no ordering guarantee).
///
/// Current mapping:
///   orders.created              → OrderId (all events for one order → same partition)
///   orders.cancelled            → OrderId (same reasoning)
///   inventory.reserved          → OrderId (saga needs to see events for the same order in order)
///   inventory.reservation-failed→ OrderId (same)
/// </summary>
public static class PartitionKeySelector
{
    public static string SelectKey(IIntegrationEvent evt) => evt switch
    {
        OrderCreatedIntegrationEvent e               => e.AggregateId,
        OrderCancelledIntegrationEvent e             => e.AggregateId,
        InventoryReservedIntegrationEvent e          => e.OrderId,
        InventoryReservationFailedIntegrationEvent e => e.OrderId,
        _                                            => evt.AggregateId
    };
}
