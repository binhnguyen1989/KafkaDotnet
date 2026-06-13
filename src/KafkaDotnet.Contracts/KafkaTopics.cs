namespace KafkaDotnet.Contracts;

public static class KafkaTopics
{
    // Orders
    public const string OrdersCreated              = "orders.created";
    public const string OrdersCancelled            = "orders.cancelled";
    public const string OrdersConfirmed            = "orders.confirmed";
    // Inventory
    public const string InventoryReserved          = "inventory.reserved";
    public const string InventoryReservationFailed = "inventory.reservation-failed";
    // Payment
    public const string PaymentRequested           = "payment.requested";
    public const string PaymentAuthorised          = "payment.authorised";
    public const string PaymentCaptured            = "payment.captured";
    public const string PaymentFailed              = "payment.failed";
    public const string PaymentRefundRequested     = "payment.refund-requested";
    public const string PaymentRefunded            = "payment.refunded";
    // CDC / infra
    public const string CdcOrdersChanges           = "cdc.orders.changes";
}

public static class ConsumerGroups
{
    public const string InventoryService    = "inventory-service";
    public const string NotificationService = "notification-service";
    public const string OrderSaga           = "order-saga";
    public const string PaymentService      = "payment-service";
    public const string PaymentSaga         = "payment-saga";
}
