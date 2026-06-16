/*
═══════════════════════════════════════════════════════════════════════════════
  LATENCY DIAGNOSIS — Customer feedback: slow billing + product unavailability
═══════════════════════════════════════════════════════════════════════════════

  Complaint 1: "Delays in billing notifications"
  Complaint 2: "Unavailability of ordered products"

  After reading every file in the saga chain, five root causes were found.
  Each has a specific file, line, and measurable impact.

──────────────────────────────────────────────────────────────────────────────
CAUSE 1 — AUTHORISE + CAPTURE ARE SEQUENTIAL IN THE SAME MESSAGE HANDLER
  File:  PaymentService/Features/Payments/Commands/ProcessPaymentCommand.cs
  Lines: 154–228

  Current code:
    AuthoriseAsync()     ← gateway call 1: ~200–500ms
    UPDATE payments
    CaptureAsync()       ← gateway call 2: ~200–500ms (runs AFTER auth completes)
    UPDATE payments
    Outbox write

  Two sequential gateway round-trips block the Kafka consumer thread for
  400–1000ms per message. With MaxConcurrentMessages=4 on InventoryService,
  the consumer can only process 4 orders simultaneously. Beyond that, Kafka
  consumer lag grows and the entire saga backs up.

  Fix: split Capture into a separate IHostedService (CaptureWorker) that polls
  Authorised payments and captures them independently. The consumer handler
  stops after Authorise and publishes PaymentAuthorised. CaptureWorker picks up
  Authorised payments and runs Capture concurrently for all of them.

  Impact: consumer thread unblocked in ~200ms instead of ~1000ms.
  Throughput: 5x improvement on payment consumer.

──────────────────────────────────────────────────────────────────────────────
CAUSE 2 — INVENTORY CONSUMER PROCESSES ITEMS SEQUENTIALLY WITHIN ONE ORDER
  File:  InventoryService/Consumers/OrderCreatedConsumer.cs
  Lines: ~100–120 (foreach over evt.LineItems)

  Current code:
    foreach (var item in evt.LineItems)
    {
        await UPDATE inventory ...        ← sequential DB write per item
        await INSERT inventory_reservations  ← sequential DB write per item
    }

  An order with 10 line items makes 20 sequential DB round-trips inside one
  handler. At 2ms per round-trip that is 40ms of unnecessary serialisation.

  Fix: batch all UPDATEs with unnest() and all INSERTs with VALUES (...),(...)
  so the entire reservation is two SQL statements regardless of item count.

──────────────────────────────────────────────────────────────────────────────
CAUSE 3 — NOTIFICATION SERVICE IS MISSING — billing notifications never sent
  File: (not found anywhere in the codebase)

  The architecture diagram shows a NotificationService that subscribes to
  orders.confirmed and payment.captured. It does not exist. No consumer
  subscribes to these topics. No billing email or push notification is ever
  sent. Customers never receive confirmation.

  Fix: implement NotificationService with consumers for:
    • orders.confirmed   → "Your order has been confirmed" email
    • payment.captured   → "Your payment of $X has been processed" email
    • orders.cancelled   → "Your order has been cancelled" email

──────────────────────────────────────────────────────────────────────────────
CAUSE 4 — CONSUMER FETCH SETTINGS LEAVE MESSAGES SITTING ON THE BROKER
  File: Infrastructure/Kafka/Consumer/KafkaConsumerBase.cs
  Lines: ConsumerConfig block

  Missing config:
    FetchMinBytes    (default 1)      — broker sends a batch as soon as 1 byte
                                        is available. But with many partitions
                                        this creates many small fetches.
    FetchMaxWaitMs   (default 500ms)  — broker will wait up to 500ms for
                                        FetchMinBytes to accumulate before
                                        responding. Default means up to 500ms
                                        of artificial delay per fetch cycle
                                        when throughput is low.

  At low-volume (e.g. 1 order/minute), a message sits on the broker for up
  to 500ms before the consumer's fetch returns it. This cascades through the
  saga: each step adds up to 500ms latency.

  Fix: set FetchMaxWaitMs=100 for latency-sensitive consumers (payment, inventory)
  and FetchMaxWaitMs=500 for throughput-sensitive consumers (notification).
  Add FetchMinBytes=1 to prevent stalling on low-volume topics.

──────────────────────────────────────────────────────────────────────────────
CAUSE 5 — OUTBOX UNCLAIMER NOT IMPLEMENTED
  File: Infrastructure/Kafka/Outbox/OutboxRelayService.cs

  The relay uses claimed_at to lock rows across pods. Comments reference a
  "ClaimExpiryMinutes" unclaimer but it does not exist. If a relay pod crashes
  mid-batch, those rows have claimed_at set but never get processed_at.
  They are permanently stuck — never relayed, never retried.

  Each stuck row = a saga event that never fires. This directly causes:
    • Product stock decremented but InventoryReserved never published
    • PaymentCaptured never published → order stays in InventoryReserved forever
    • Billing notification topic never gets a message

  Fix: implement OutboxClaimExpiryService that resets claimed_at on rows
  where claimed_at < NOW() - interval '5 minutes' and processed_at IS NULL.

═══════════════════════════════════════════════════════════════════════════════
*/
