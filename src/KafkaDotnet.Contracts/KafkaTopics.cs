namespace KafkaDotnet.Contracts;

public static class KafkaTopics
{
    public const string OrdersCreated           = "orders.created";
    public const string OrdersCancelled         = "orders.cancelled";
    public const string InventoryReserved       = "inventory.reserved";
    public const string InventoryReservationFailed = "inventory.reservation-failed";
    public const string CdcOrdersChanges        = "cdc.orders.changes";
    public const string OutboxEvents            = "outbox.events";
}

public static class ConsumerGroups
{
    public const string InventoryService    = "inventory-service";
    public const string NotificationService = "notification-service";
    public const string OrderSaga           = "order-saga";
}
