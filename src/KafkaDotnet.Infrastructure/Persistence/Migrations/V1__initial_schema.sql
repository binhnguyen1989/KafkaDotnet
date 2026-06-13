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
    next_retry_after TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

-- Relay poll: unprocessed, due for retry, retries < 5
CREATE INDEX ix_outbox_relay_poll
    ON outbox_messages (processed_at, next_retry_after, occurred_on)
    WHERE processed_at IS NULL AND retry_count < 5;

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
    -- One payment per order enforced at DB level
    CONSTRAINT uq_payments_order_id UNIQUE (order_id)
);

-- Look up by order during saga
CREATE INDEX ix_payments_order_id  ON payments(order_id);
-- Look up pending payments for reconciliation background job
CREATE INDEX ix_payments_status    ON payments(status) WHERE status IN ('Pending','Authorised');

-- ── Add orders.confirmed to order status (run if adding to existing schema) ────
-- ALTER TABLE orders ADD COLUMN IF NOT EXISTS confirmed_at TIMESTAMPTZ;
