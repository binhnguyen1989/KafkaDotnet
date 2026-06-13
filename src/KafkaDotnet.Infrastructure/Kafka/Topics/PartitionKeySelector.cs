using KafkaDotnet.Contracts.Events;
using KafkaDotnet.SharedKernel.Abstractions;

namespace KafkaDotnet.Infrastructure.Kafka.Topics;

/// <summary>
/// Controls the partition key (message Key) for each integration event type.
/// The broker applies murmur2(key) mod num_partitions to select the partition.
/// Same key → same partition → total ordering for all events with that key.
///
/// Strategy: use OrderId as the partition key for ALL saga-related events.
/// This guarantees that the OrderService saga consumer sees:
///   OrderCreated → InventoryReserved → PaymentAuthorised → PaymentCaptured
/// all on the same partition, in arrival order, regardless of throughput.
/// </summary>
public static class PartitionKeySelector
{
    public static string SelectKey(IIntegrationEvent evt) => evt switch
    {
        // Orders — AggregateId IS the OrderId
        OrderCreatedIntegrationEvent e               => e.AggregateId,
        OrderCancelledIntegrationEvent e             => e.AggregateId,
        OrderConfirmedIntegrationEvent e             => e.AggregateId,

        // Inventory — route by OrderId so saga sees inventory events on same partition as order
        InventoryReservedIntegrationEvent e          => e.OrderId,
        InventoryReservationFailedIntegrationEvent e => e.OrderId,

        // Payment — all payment events keyed by OrderId for saga correlation
        PaymentAuthorisedIntegrationEvent e          => e.OrderId,
        PaymentCapturedIntegrationEvent e            => e.OrderId,
        PaymentFailedIntegrationEvent e              => e.OrderId,
        PaymentRefundRequestedIntegrationEvent e     => e.OrderId,
        PaymentRefundedIntegrationEvent e            => e.OrderId,

        _                                            => evt.AggregateId
    };
}
