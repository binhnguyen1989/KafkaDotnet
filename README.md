# KafkaDotnet — .NET 9 + Kafka Reference Architecture

Production-grade event-driven architecture with full duplicate message handling.

## Stack

| Concern | Technology |
|---|---|
| Runtime | .NET 9 / ASP.NET Core |
| Messaging | Apache Kafka 3.7 (kRaft — no ZooKeeper) |
| Schema | Confluent Schema Registry (JSON) |
| ORM | EF Core 9 (write) + Dapper (read/Outbox poll) |
| Cache / Idempotency | Redis 7 |
| CDC | Debezium 2.7 + PostgreSQL WAL |
| Orchestration | Kubernetes |
| Observability | OpenTelemetry → Prometheus → Grafana |

---

## Duplicate message handling — three layers

### Layer 1 — Natural idempotency (free)
Any operation that is safe to repeat needs no extra machinery.
- Read model upserts: `INSERT ... ON CONFLICT DO UPDATE`
- Setting absolute state (not incrementing)

### Layer 2 — Redis SET NX (fast path)
Used for high-volume read-model projections where the downstream write is itself idempotent.

```csharp
// Infrastructure/Idempotency/IdempotencyServices.cs
bool isNew = await redis.StringSetAsync(
    $"idem:{consumerGroup}:{eventId}", "1",
    TimeSpan.FromHours(24), When.NotExists);
if (!isNew) return; // skip duplicate
```

**Risk**: Redis and DB are separate systems. If the DB write succeeds but the
Redis SET fails, the next delivery re-runs the DB write. Acceptable when the
write is idempotent (upsert). Not acceptable for inventory decrements.

### Layer 3 — DB transactional idempotency (strongest)
Used for any financially sensitive operation (inventory, payments, balance updates).
The idempotency row and the business write are committed in the **same database transaction**.

```csharp
// InventoryService/Consumers/OrderCreatedConsumer.cs
await using var tx = await conn.BeginTransactionAsync();

// 1. Insert idempotency record — ON CONFLICT DO NOTHING returns null = duplicate
bool isNew = await idempotency.TryMarkProcessedAsync(group, eventId, conn, tx, ct);
if (!isNew) { await tx.RollbackAsync(); return; }

// 2. Business write (inventory decrement)
await conn.ExecuteAsync("UPDATE inventory SET quantity = quantity - @Qty ...", tx);

// 3. Write result to Outbox (same TX)
await conn.ExecuteAsync("INSERT INTO outbox_messages ...", tx);

await tx.CommitAsync();
// Only after commit — commit the Kafka offset
consumer.Commit();
```

### Offset commit rules (non-negotiable)
- `EnableAutoCommit = false` on all consumers
- Commit offset **after** processing succeeds — never before
- On DLT: commit offset so the main partition makes progress

---

## Project structure

```
src/
  KafkaDotnet.SharedKernel/       AggregateRoot, ValueObject, IIdempotencyService, IOutboxWriter
  KafkaDotnet.Contracts/          IIntegrationEvent implementations, KafkaTopics constants
  KafkaDotnet.Domain/             Order aggregate, domain events, repository interfaces
  KafkaDotnet.Infrastructure/
    Persistence/                  AppDbContext, EF configurations, migrations SQL, repositories
    Kafka/
      Outbox/                     OutboxMessage entity, OutboxWriter, OutboxRelayService
      Consumer/                   KafkaConsumerBase<T> — idempotency + retry + DLT
    Idempotency/                  DbIdempotencyService, RedisIdempotencyService
  KafkaDotnet.OrderService/       ASP.NET Core API — CreateOrder command, controller, Program.cs
  KafkaDotnet.InventoryService/   Kafka consumer — OrderCreatedConsumer with DB idempotency
k8s/
  kafka/                          StatefulSet (kRaft, 3 brokers), PDB
  services/                       Order+Inventory deployments, HPA, PDB
docker/
  prometheus.yml
  register-debezium.sh            Register CDC connector via REST API
docker-compose.yml                Full local stack (Kafka×3 kRaft, PG, Redis, Schema Registry, Debezium)
```

---

## Quick start

```bash
# Start full stack
docker compose up -d

# Wait for Kafka to be ready, then register Debezium CDC connector
sleep 30 && chmod +x docker/register-debezium.sh && ./docker/register-debezium.sh

# Create an order
curl -X POST http://localhost:5001/api/orders \
  -H "Content-Type: application/json" \
  -d '{
    "customerId": "cust-001",
    "lineItems": [
      { "productId": "prod-001", "productName": "Widget", "quantity": 2, "unitPrice": 9.99 }
    ]
  }'

# Watch the Outbox relay
docker compose logs -f order-service | grep -i outbox

# Grafana
open http://localhost:3000  # admin / admin
```

---

## Idempotency decision matrix

| Operation | Strategy | Why |
|---|---|---|
| Read model projection (upsert) | Natural | `ON CONFLICT DO UPDATE` is safe to repeat |
| Notification send | Redis SET NX | Fast; duplicate notification is low risk |
| Inventory decrement | DB transactional | Double-decrement = data loss |
| Payment debit | DB transactional | Double-charge = compliance failure |
| Saga step | DB transactional | State machine transitions are not idempotent |

---

## kRaft (no ZooKeeper)

All three brokers run `KAFKA_CFG_PROCESS_ROLES=broker,controller`.
The quorum voters list is hardcoded via `KAFKA_CFG_CONTROLLER_QUORUM_VOTERS`.
A majority (2/3) is needed for leader election — losing 2 brokers stops the cluster.

The `KAFKA_KRAFT_CLUSTER_ID` must be the **same** across all brokers and generated once:
```bash
kafka-storage.sh random-uuid  # generate once, paste into compose/k8s
```
