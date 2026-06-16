-- ============================================================
-- V1__initial_schema.sql
-- Run via flyway or manually before first deployment
-- ============================================================

-- ── Orders ────────────────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS orders (
    id          UUID        PRIMARY KEY,
    customer_id VARCHAR(100) NOT NULL,
    status      VARCHAR(50)  NOT NULL DEFAULT 'Pending',
    created_at  TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ,
    version     INT          NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS order_line_items (
    id          UUID         PRIMARY KEY,
    order_id    UUID         NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    product_id  VARCHAR(100) NOT NULL,
    product_name VARCHAR(200) NOT NULL,
    quantity    INT          NOT NULL CHECK (quantity > 0),
    unit_price  NUMERIC(18,2) NOT NULL,
    currency    VARCHAR(3)   NOT NULL DEFAULT 'USD'
);

CREATE INDEX ix_order_line_items_order_id ON order_line_items(order_id);

-- ── Inventory ─────────────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS inventory (
    product_id  VARCHAR(100) PRIMARY KEY,
    quantity    INT          NOT NULL DEFAULT 0 CHECK (quantity >= 0),
    updated_at  TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

-- ── Outbox ────────────────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS outbox_messages (
    id               UUID         PRIMARY KEY,
    aggregate_id     VARCHAR(100) NOT NULL,
    event_type       VARCHAR(200) NOT NULL,
    payload          JSONB        NOT NULL,
    occurred_on      TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    processed_at     TIMESTAMPTZ,
    error            TEXT,
    retry_count      INT          NOT NULL DEFAULT 0,
    -- Exponential backoff: relay skips rows where next_retry_after > NOW()
    next_retry_after TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    -- claimed_at: set when a relay pod picks up the row; cleared on success/failure.
    -- Prevents two relay pods from producing the same message simultaneously.
    -- If a pod crashes, UnclaimedExpiredRowsJob resets rows where claimed_at < NOW() - 5min.
    claimed_at       TIMESTAMPTZ
);

-- Relay poll: unprocessed, due for retry, retries < 5
CREATE INDEX ix_outbox_relay_poll
    ON outbox_messages (processed_at, next_retry_after, occurred_on)
    WHERE processed_at IS NULL AND retry_count < 5 AND claimed_at IS NULL;

-- ── Processed messages (DB-level idempotency) ─────────────────────────────────

CREATE TABLE IF NOT EXISTS processed_messages (
    consumer_group VARCHAR(100) NOT NULL,
    event_id       UUID         NOT NULL,
    processed_at   TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    PRIMARY KEY (consumer_group, event_id)
);

-- Cleanup index: remove old entries via cron / background job (TTL = 7 days)
CREATE INDEX ix_processed_messages_at ON processed_messages(processed_at);

-- ── Enable logical replication for Debezium CDC ───────────────────────────────
-- (requires postgres.conf: wal_level = logical)
-- SELECT pg_create_logical_replication_slot('debezium_slot', 'pgoutput');
-- ALTER TABLE orders REPLICA IDENTITY FULL;
-- ALTER TABLE order_line_items REPLICA IDENTITY FULL;

-- ── Payments ──────────────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS payments (
    id                   UUID          PRIMARY KEY,
    order_id             VARCHAR(100)  NOT NULL,
    customer_id          VARCHAR(100)  NOT NULL,
    amount               NUMERIC(18,2) NOT NULL CHECK (amount > 0),
    currency             CHAR(3)       NOT NULL,
    status               VARCHAR(30)   NOT NULL DEFAULT 'Pending',
    gateway_reference    VARCHAR(200),
    failure_reason       TEXT,
    failure_code         VARCHAR(100),
    attempt_count        INT           NOT NULL DEFAULT 0,
    -- Tokenised payment method — NEVER store raw PAN
    method_type          VARCHAR(50)   NOT NULL,
    method_last4         CHAR(4)       NOT NULL,
    method_expiry_month  CHAR(2)       NOT NULL,
    method_expiry_year   CHAR(4)       NOT NULL,
    method_token         VARCHAR(500)  NOT NULL,  -- vault/gateway token reference
    created_at           TIMESTAMPTZ   NOT NULL DEFAULT NOW(),
    updated_at           TIMESTAMPTZ,
    version              INT           NOT NULL DEFAULT 0,
    -- Set by PaymentCaptureWorker when attempting capture — prevents double-capture
    -- Reset to NULL on completion (success or failure)
    capture_attempted_at TIMESTAMPTZ,
    -- One payment per order enforced at DB level
    CONSTRAINT uq_payments_order_id UNIQUE (order_id)
);

-- Look up by order during saga
CREATE INDEX ix_payments_order_id  ON payments(order_id);
-- Look up pending payments for reconciliation background job
CREATE INDEX ix_payments_status    ON payments(status) WHERE status IN ('Pending','Authorised');

-- ── Add orders.confirmed to order status (run if adding to existing schema) ────
-- ALTER TABLE orders ADD COLUMN IF NOT EXISTS confirmed_at TIMESTAMPTZ;

-- ── Inventory reservations (prevents phantom inventory loss on pod crash) ─────
-- When InventoryService decrements stock but crashes before writing the outbox
-- row, the stock stays decremented with no saga event published. Products appear
-- unavailable even though no order was confirmed.
--
-- Fix: write a reservation row ATOMICALLY with the decrement in the same TX.
-- The reservation is released (deleted) on OrderConfirmed (saga success) or
-- OrderCancelled (saga compensation). Orphaned reservations (no order event
-- in > 1hr) are released by InventoryReconciliationJob.
CREATE TABLE IF NOT EXISTS inventory_reservations (
    id           UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id     VARCHAR(100) NOT NULL,
    product_id   VARCHAR(100) NOT NULL REFERENCES inventory(product_id),
    quantity     INT          NOT NULL CHECK (quantity > 0),
    reserved_at  TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    released_at  TIMESTAMPTZ,
    CONSTRAINT uq_reservation_order_product UNIQUE (order_id, product_id)
);

-- Released = NULL means active reservation
CREATE INDEX ix_inventory_reservations_active
    ON inventory_reservations(order_id)
    WHERE released_at IS NULL;

-- Orphan detection (order event never arrived)
CREATE INDEX ix_inventory_reservations_age
    ON inventory_reservations(reserved_at)
    WHERE released_at IS NULL;
